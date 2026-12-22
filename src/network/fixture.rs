//! 网络单元测试使用最小传输资源，不启用通用入站。
use super::*;
use crate::transfer::WindowConfig;

impl ConnectionId {
    pub(crate) fn for_test() -> Self {
        Self(next_id().unwrap())
    }
}

pub(super) fn isolated(sources: usize, routes: usize, deadline: Duration) -> Network {
    let pool = Pool::new(
        WindowConfig {
            requests: 1,
            task_requests: 1,
            bytes: 1,
            disk_jobs: 1,
            disk_high: 1,
            disk_low: 0,
        },
        1,
    )
    .unwrap();
    let net = Network::new(Arc::new(Notify::new()), pool, Arc::default());
    net.configure(
        Limits {
            connections: 1,
            per_task: 1,
            per_ip: 1,
            per_origin: 1,
            streams_per_connection: 1,
            task_streams: 1,
            sources,
            routes,
            dialing: 1,
            dials_per_second: 1,
            inbound: 0,
            callback_reserve: 0,
            negotiations: 0,
            probes: 0,
            tickets: 0,
            timeout: deadline,
            attempt_timeout: deadline,
            retry: Duration::from_secs(1),
        },
        Policy::default(),
    )
    .unwrap();
    net
}
