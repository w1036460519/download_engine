//! C ABI 只管理本机服务的生命周期，不跨语言分配返回值或保存指针。
use crate::{
    api,
    config::Config,
    error::{TaskError, TaskResult, failed, input},
    listener::Listener,
    logging,
    service::Service,
};
use std::{
    ffi::{CStr, c_char},
    panic::catch_unwind,
    sync::{Arc, Mutex},
};

#[derive(serde::Deserialize)]
struct Startup {
    /// 宿主为本次连接生成的令牌。热重启会换新，不能写入日志或随配置入库。
    auth_token: String,
    /// 配置字段和令牌在同一层 JSON 中，运行时更新设置只需要这部分。
    #[serde(flatten)]
    config: Config,
}

// 按字段声明顺序先停止接收请求并等待在途操作，再释放下载服务。
struct Engine {
    listener: Listener,
    service: Arc<Service>,
}

static ENGINE: Mutex<Option<Engine>> = Mutex::new(None);

fn listen(token: String, client_id: String, service: &Arc<Service>) -> TaskResult<Listener> {
    let service = Arc::clone(service);
    Listener::start(token, move |method, target, body| {
        api::route(&service, &client_id, method, target, body)
    })
    .inspect_err(|error| logging::io_error("start_listener", error))
    .map_err(failed)
}

/// 启动失败时宿主只能收到负数。把失败阶段留在日志中，不打印包含令牌的配置。
fn start_code(error: &TaskError) -> i32 {
    match error {
        TaskError::InvalidInput(_) => -3,
        TaskError::Service(_) => -1,
        _ => -5,
    }
}

fn start(bytes: &[u8]) -> TaskResult<u16> {
    let Startup { auth_token, config } =
        serde_json::from_slice(bytes).map_err(|_| input("启动参数无效"))?;
    if auth_token.len() != 64 || !auth_token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(input("本地服务令牌无效"));
    }
    config.validate()?;
    let mut guard = ENGINE
        .lock()
        .map_err(|_| TaskError::Service("下载服务锁异常".into()))?;
    let client = config.client_id.clone();
    if let Some(engine) = guard.as_mut() {
        // 先确认新端口和配置都可用。任一步失败，旧端口仍然可以接收请求。
        return logging::with_logging(|| {
            let listener = listen(auth_token, client, &engine.service)?;
            engine.service.configure(config)?;
            engine.listener = listener;
            let port = engine.listener.port();
            tracing::info!(
                operation = "engine_start",
                code = 0_u8,
                port,
                reused = true,
                "已复用下载服务并更换监听端口"
            );
            Ok(port)
        });
    }
    logging::open(&config.document_path);
    let result = logging::with_logging(|| {
        let service = Arc::new(Service::start(config)?);
        let listener = listen(auth_token, client, &service)?;
        let port = listener.port();
        *guard = Some(Engine { listener, service });
        tracing::info!(
            operation = "engine_start",
            code = 0_u8,
            port,
            reused = false,
            "本机下载服务已就绪"
        );
        Ok(port)
    });
    if let Err(error) = &result {
        // 关闭会话后只能输出到控制台。先写入失败结果，让启动失败也能从文件回溯。
        logging::with_logging(|| {
            tracing::error!(
                operation = "engine_start",
                code = start_code(error),
                "下载服务启动失败"
            )
        });
        logging::close();
    }
    result
}

/// 返回监听的回环端口，失败时返回负错误码。
/// # Safety
/// 参数须为空或在本次调用期间保持可读的 NUL 结尾 UTF-8 JSON。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn engine_start(config: *const c_char) -> i32 {
    catch_unwind(|| {
        if config.is_null() {
            logging::with_logging(|| tracing::warn!(operation = "engine_start", code = -3, "启动配置指针为空"));
            return -3;
        }
        // SAFETY: 调用方保证字符串直到返回前一直有效，不保留其指针。
        let bytes = unsafe { CStr::from_ptr(config) }.to_bytes();
        match start(bytes) {
            Ok(port) => i32::from(port),
            Err(error) => {
                // 参数校验早于日志目录初始化，这里只输出校验器给出的固定提示。
                let code = start_code(&error);
                if let TaskError::InvalidInput(reason) | TaskError::Service(reason) = &error {
                    logging::with_logging(|| tracing::warn!(operation = "engine_start", code, %reason, "启动配置或服务状态异常"));
                }
                code
            }
        }
    })
    .unwrap_or(-1)
}

#[unsafe(no_mangle)]
pub extern "C" fn engine_stop() {
    let _ = catch_unwind(|| {
        let mut guard = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(engine) = guard.take() {
            logging::with_logging(|| {
                drop(engine);
                tracing::info!(operation = "engine_stop", code = 0_u8);
            });
        }
        logging::close();
        ENGINE.clear_poison();
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_start_flushes_stage_and_code_without_logging_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("application");
        std::fs::create_dir(&app).unwrap();
        // 用同名文件占住数据库目录，稳定复现初始化失败，无需监听本机端口。
        std::fs::write(app.join("db"), b"occupied").unwrap();
        let token = "a1".repeat(32);
        let config = serde_json::json!({
            "client_id": "private-client", "auth_token": token, "document_path": dir.path(),
            "max_concurrent_downloads": 2, "dl_rate_limit": 0, "max_retries": 1,
            "network_type": 1, "allow_mobile_data": false
        });
        let bytes = std::ffi::CString::new(config.to_string()).unwrap();
        // SAFETY: bytes 在调用期间持有以 NUL 结尾的配置。
        assert_eq!(unsafe { engine_start(bytes.as_ptr()) }, -5);
        let mut lines = String::new();
        for file in std::fs::read_dir(app.join("logs")).unwrap() {
            lines.push_str(&std::fs::read_to_string(file.unwrap().path()).unwrap());
        }
        assert!(!lines.contains(&token));
        assert!(!lines.contains("private-client"));
        assert!(!lines.contains(dir.path().to_str().unwrap()));
        let events: Vec<serde_json::Value> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            events
                .iter()
                .any(|e| e["operation"] == "create_db_dir" && e["io_kind"].is_string())
        );
        assert!(
            events
                .iter()
                .any(|e| e["operation"] == "engine_start" && e["code"] == -5)
        );
    }

    #[test]
    fn reject_invalid_startup_without_opening_a_socket() {
        // SAFETY: 空指针和静态字符串都符合约定。
        unsafe {
            assert_eq!(engine_start(std::ptr::null()), -3);
            assert_eq!(engine_start(c"{}".as_ptr()), -3);
        }
    }
}
