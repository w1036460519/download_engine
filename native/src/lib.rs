//! Flutter 原生宿主。仅生命周期入口跨越 C 边界，业务请求走带令牌的回环服务。
#![deny(unsafe_op_in_unsafe_fn)]

mod api;
mod config;
mod outputs;
mod sources;

use api::Service;
use config::Settings;
use download_loopback::Listener;
use std::{
    ffi::{CStr, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};
use tokio::runtime::{Builder, Runtime};

/// 宿主启动契约。发生不兼容变更时与 Flutter 同步升级，独立于发布版本。
const API_VERSION: u16 = 5;

static ENGINE: Mutex<Option<Engine>> = Mutex::new(None);

struct Engine {
    listener: Listener,
    service: Arc<Service>,
    runtime: Runtime,
}

impl Engine {
    fn listen(token: String, service: &Arc<Service>, runtime: &Runtime) -> Result<Listener, i32> {
        let service = service.clone();
        let handle = runtime.handle().clone();
        let events = service.events.clone();
        Listener::start_with_events(
            token,
            move |method, path, body| handle.block_on(service.handle(method, path, body)),
            events,
        )
        .map_err(|_| -1)
    }

    fn stop(self) {
        // 先停止接收并等所有在途请求返回，之后才能独占运行时关闭驱动和数据库。
        drop(self.listener);
        if let Ok(service) = Arc::try_unwrap(self.service) {
            if let Err(error) = self.runtime.block_on(service.kernel.shutdown()) {
                tracing::error!(?error, "内核退出失败");
            }
        } else {
            tracing::error!("内核退出时仍有请求持有服务");
        }
    }
}

fn start(bytes: &[u8]) -> Result<u16, i32> {
    let (auth_token, settings) = Settings::parse(bytes)?;
    let mut engine = ENGINE.lock().map_err(|_| -1)?;
    if let Some(running) = engine.as_mut() {
        // Flutter 热重启只轮换令牌和监听端口，不能悄悄切换目录或授权。
        if running.service.settings != settings {
            return Err(-3);
        }
        running.listener = Engine::listen(auth_token, &running.service, &running.runtime)?;
        return Ok(running.listener.port());
    }
    let logs = api::Logs::default();
    let worker_log = logs.clone();
    let runtime = Builder::new_multi_thread()
        .on_thread_start(move || {
            worker_log.storage.attach_worker();
            worker_log.transfers.attach_worker();
        })
        .worker_threads(3)
        .enable_all()
        .thread_name("download-kernel")
        .build()
        .map_err(|_| -1)?;
    let service = Arc::new(runtime.block_on(Service::open(settings, logs))?);
    let listener = match Engine::listen(auth_token, &service, &runtime) {
        Ok(listener) => listener,
        Err(code) => {
            if let Ok(service) = Arc::try_unwrap(service) {
                let _ = runtime.block_on(service.kernel.shutdown());
            }
            return Err(code);
        }
    };
    // 打开数据库与调度分开，离线宿主等待首次允许联网，暂停任务不启动驱动。
    if !service.settings.start_offline && runtime.block_on(service.schedule_sources()).is_err() {
        drop(listener);
        if let Ok(service) = Arc::try_unwrap(service) {
            let _ = runtime.block_on(service.kernel.shutdown());
        }
        return Err(-5);
    }
    let port = listener.port();
    *engine = Some(Engine {
        listener,
        service,
        runtime,
    });
    Ok(port)
}

/// 仅传精确字节串 `{"probe":"kernel"}` 时，返回 65536 加接口版本，不启动或修改会话。
/// 正常配置启动成功时返回 IPv4 回环端口。失败为负数，已有会话继续运行。
///
/// # Safety
/// config 为空或指向调用期间有效的 NUL 结尾 UTF-8 JSON。请从宿主同步线程调用。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn engine_start(config: *const c_char) -> i32 {
    if config.is_null() {
        return -3;
    }
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: 仅在调用期间借用宿主提供的 C 字符串，所有保存的字段均已复制。
        let bytes = unsafe { CStr::from_ptr(config) }.to_bytes();
        // 先于配置解析、目录访问和引擎锁。探测没有令牌，热重启时也不会撤销旧客户端。
        if bytes == br#"{"probe":"kernel"}"# {
            return 65_536 + i32::from(API_VERSION);
        }
        start(bytes).map(i32::from).unwrap_or_else(|e| e)
    }))
    .unwrap_or(-1)
}

/// 同步停止。重复调用无副作用。请从宿主同步线程调用。
#[unsafe(no_mangle)]
pub extern "C" fn engine_stop() {
    let _ = catch_unwind(|| {
        let mut guard = ENGINE.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(engine) = guard.take() {
            engine.stop();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    #[test]
    fn only_the_exact_probe_is_accepted_without_starting_or_opening_storage() {
        let probe = c"{\"probe\":\"kernel\"}";
        // SAFETY: 两次调用的参数在函数返回前均保持有效且以 NUL 结尾。
        assert_eq!(unsafe { engine_start(probe.as_ptr()) }, 65_541);
        let dir = tempfile::tempdir().unwrap();
        let mixed = CString::new(
            serde_json::json!({
                "probe":"kernel", "client_id":"probe", "document_path":dir.path(),
                "auth_token":"a".repeat(64), "start_offline":true
            })
            .to_string(),
        )
        .unwrap();
        assert_eq!(unsafe { engine_start(mixed.as_ptr()) }, -3);
        assert!(ENGINE.lock().unwrap().is_none());
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
