//! 仅用于回环协议测试的隔离内核和预算。
use download_kernel::{
    ControlBudget,
    Direction::{Download as Down, Upload},
    EngineHandle,
    controller::{Config, Slots},
    network::{Limits, Policy},
    transfer::WindowConfig,
};
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;
pub const TIME: Duration = Duration::from_secs(10);
pub fn limits() -> Limits {
    Limits {
        connections: 8,
        per_task: 3,
        per_ip: 6,
        per_origin: 6,
        streams_per_connection: 4,
        task_streams: 4,
        sources: 8,
        routes: 4,
        dialing: 4,
        dials_per_second: 100,
        inbound: 0,
        callback_reserve: 0,
        negotiations: 0,
        probes: 0,
        tickets: 0,
        timeout: TIME,
        attempt_timeout: TIME,
        retry: Duration::from_secs(1),
    }
}
pub fn controller(windows: WindowConfig) -> Config {
    Config {
        slots: Slots {
            downloads: 3,
            uploads: 1,
        },
        windows,
        queue_capacity: 32.try_into().unwrap(),
        completed_history: 16.try_into().unwrap(),
    }
}
pub fn control() -> ControlBudget {
    ControlBudget {
        messages_per_second: 100000.try_into().unwrap(),
        burst_messages: 256.try_into().unwrap(),
        bytes_per_second: 100000000.try_into().unwrap(),
        burst_bytes: 131072.try_into().unwrap(),
        max_message: 65536.try_into().unwrap(),
        max_waiters: 16.try_into().unwrap(),
    }
}
pub async fn open(
    dir: &TempDir,
    limits: Limits,
    windows: WindowConfig,
) -> (EngineHandle, JoinHandle<()>) {
    let (h, w) = EngineHandle::open(controller(windows), dir.path().join("kernel.db"))
        .await
        .unwrap();
    h.network().configure(limits, Policy::default()).unwrap();
    for dir in [Down, Upload] {
        h.bandwidth().set_control(dir, control()).unwrap();
    }
    (h, w)
}
