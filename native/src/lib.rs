//! Flutter 原生宿主。仅生命周期入口跨越 C 边界，业务请求走带令牌的回环服务。
#![deny(unsafe_op_in_unsafe_fn)]

mod api;
mod config;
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
        Listener::start(token, move |method, path, body| {
            handle.block_on(service.handle(method, path, body))
        })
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
    let storage_log = download_kernel::storage::StorageLog::default();
    let worker_log = storage_log.clone();
    let runtime = Builder::new_multi_thread()
        .on_thread_start(move || worker_log.attach_worker())
        .worker_threads(3)
        .enable_all()
        .thread_name("download-kernel")
        .build()
        .map_err(|_| -1)?;
    let service = Arc::new(runtime.block_on(Service::open(settings, storage_log))?);
    let listener = match Engine::listen(auth_token, &service, &runtime) {
        Ok(listener) => listener,
        Err(code) => {
            if let Ok(service) = Arc::try_unwrap(service) {
                let _ = runtime.block_on(service.kernel.shutdown());
            }
            return Err(code);
        }
    };
    let port = listener.port();
    *engine = Some(Engine {
        listener,
        service,
        runtime,
    });
    Ok(port)
}

/// 成功时返回 IPv4 回环端口。失败为负数，已有会话继续运行。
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
