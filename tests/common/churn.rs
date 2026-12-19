//! 仅测试进程使用。可提高独立进程内的同一任务重连次数，观察内存高水位。
use download_kernel::{EngineHandle, Scope};

pub(super) fn rounds() -> usize {
    let n = std::env::var("KERNEL_CHURN_ROUNDS").map_or(32, |s| s.parse().expect("需要整数轮次"));
    assert!((1..=8192).contains(&n));
    n
}

pub(super) async fn assert_drained(h: &EngineHandle) {
    let state = h.management().session().await.unwrap();
    let net = state.network;
    assert_eq!(
        (
            net.connected,
            net.inbound,
            net.dialing,
            net.draining,
            net.streams,
            net.occupied
        ),
        (0, 0, 0, 0, 0, 0)
    );
    assert_eq!((state.active.downloads, state.active.uploads), (0, 0));
    assert_eq!(state.windows, Default::default());
    let limit = h.management().limit(Scope::Combined).await.unwrap();
    assert_eq!((limit.usage.held, limit.waiting), (0, 0));
}
