//! Native and standalone hosts share a single initialized download service.
#![deny(unsafe_op_in_unsafe_fn)]
mod api;
mod config;
mod gateway;
mod media;
mod outputs;
#[cfg(feature = "peers")]
mod peers;
mod sources;
use gateway::Host;
#[cfg(feature = "server")]
pub use gateway::run_server;
use std::{
    net::TcpListener,
    panic::catch_unwind,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    task::JoinHandle,
};

const API_VERSION: u16 = 7;
static ENGINE: Mutex<Option<Engine>> = Mutex::new(None);
struct Engine {
    host: Arc<Host>,
    runtime: Runtime,
    listener: Option<(u16, JoinHandle<()>)>,
}
impl Engine {
    fn port(&mut self) -> Result<i32, i32> {
        if let Some((port, task)) = &self.listener {
            if !task.is_finished() {
                return Ok((*port).into());
            }
        }
        let _guard = self.runtime.enter();
        let tcp = TcpListener::bind(("127.0.0.1", 0)).map_err(|_| -1)?;
        tcp.set_nonblocking(true).map_err(|_| -1)?;
        let port = tcp.local_addr().map_err(|_| -1)?.port();
        let socket = tokio::net::TcpListener::from_std(tcp).map_err(|_| -1)?;
        let host = self.host.clone();
        let app = gateway::router(host.clone(), format!("127.0.0.1:{port}"), false);
        let task = self.runtime.spawn(async move {
            let _ = axum::serve(socket, app)
                .with_graceful_shutdown(host.stop.clone().cancelled_owned())
                .await;
        });
        self.listener = Some((port, task));
        Ok(port.into())
    }
}
fn start() -> Result<i32, i32> {
    let mut guard = ENGINE.lock().map_err(|_| -1)?;
    if let Some(e) = guard.as_mut() {
        return e.port().map(|_| 0);
    }
    #[cfg(feature = "libtorrent-check")]
    {
        static CHECKED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if !CHECKED.get_or_init(download_libtorrent_sys::session_check) {
            return Err(-1);
        }
    }
    let host = Arc::new(Host::default());
    let runtime = Builder::new_multi_thread()
        .worker_threads(3)
        .thread_name("download-kernel")
        .enable_all()
        .build()
        .map_err(|_| -1)?;
    let mut engine = Engine {
        host,
        runtime,
        listener: None,
    };
    engine.port()?;
    *guard = Some(engine);
    Ok(0)
}
#[unsafe(no_mangle)]
pub extern "C" fn engine_start() -> i32 {
    catch_unwind(start).unwrap_or(Err(-1)).unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn engine_get_port() -> i32 {
    catch_unwind(|| ENGINE.lock().ok()?.as_mut()?.port().ok())
        .ok()
        .flatten()
        .unwrap_or(0)
}
#[unsafe(no_mangle)]
pub extern "C" fn engine_stop() {
    let _ = catch_unwind(|| {
        let mut guard = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(mut e) = guard.take() {
            e.host.stop.cancel();
            e.runtime.block_on(async {
                if let Some((_, task)) = e.listener.take() {
                    let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
                }
                e.host.shutdown().await;
            });
            e.runtime.shutdown_timeout(Duration::from_secs(3));
        }
    });
}
#[cfg(test)]
mod lifecycle {
    use super::*;
    #[test]
    fn repeated_start_and_stop() {
        assert_eq!(engine_get_port(), 0);
        assert_eq!(engine_start(), 0);
        let port = engine_get_port();
        assert!(port > 0);
        assert_eq!(engine_start(), 0);
        assert_eq!(port, engine_get_port());
        {
            let guard = ENGINE.lock().unwrap();
            guard.as_ref().unwrap().listener.as_ref().unwrap().1.abort();
        }
        std::thread::sleep(Duration::from_millis(30));
        assert!(engine_get_port() > 0);
        engine_stop();
        engine_stop();
        assert_eq!(engine_get_port(), 0);
    }
}
