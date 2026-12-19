//! 虚拟时间模拟网络和磁盘进度。释放请求对象表示实际文件使用者已经退出。
use download_kernel::{
    Direction::*,
    EngineHandle, Error, Limit, PeerId,
    Protocol::{self, *},
    Scope, TaskId, TaskKey,
    controller::{Command, Config, Outcome, Phase, Slots, Target},
    transfer::{DiskId, DiskUsage, WindowConfig, WindowUsage},
};
use std::{io::ErrorKind, time::Duration};
use tokio::{
    task::{JoinHandle, yield_now},
    time::Instant,
};

const SLOW: DiskId = DiskId(1);
const FAST: DiskId = DiskId(2);

fn config() -> Config {
    Config {
        slots: Slots {
            downloads: 3,
            uploads: 3,
        },
        windows: WindowConfig {
            requests: 4,
            task_requests: 3,
            bytes: 16,
            disk_jobs: 4,
            disk_high: 10,
            disk_low: 3,
        },
        queue_capacity: 3.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    }
}

async fn add(h: &EngineHandle, p: Protocol) -> TaskId {
    let command = Command::Add {
        key: TaskKey {
            protocol: p,
            fingerprint: "fixture".into(),
            destination: "tmp".into(),
        },
        size: 1000,
        paused: false,
    };
    let Outcome::Added(id) = h.submit(command).await.unwrap().wait().await.unwrap() else {
        panic!()
    };
    id
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(120)
}

async fn finish(h: EngineHandle, w: JoinHandle<()>) {
    assert_eq!(h.window_usage(), WindowUsage::default());
    assert_eq!(h.disk_usage(SLOW), DiskUsage::default());
    assert_eq!(h.disk_usage(FAST), DiskUsage::default());
    assert_eq!(h.bandwidth().usage(Scope::Combined).held, 0);
    h.close().await.unwrap();
    w.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn invalid_windows_ranges_and_duplicate_writes_never_consume_resources() {
    let mut invalid = config();
    invalid.windows.disk_low = invalid.windows.disk_high;
    assert_eq!(
        EngineHandle::start(invalid).err(),
        Some(Error::InvalidInput)
    );
    let (h, w) = EngineHandle::start(config()).unwrap();
    let id = add(&h, Ed2k).await;
    let a = h.download_ready(id).await.unwrap();
    for range in [0..0, 0..11, 999..1001] {
        assert_eq!(
            a.try_reserve(SLOW, range, deadline()).err(),
            Some(Error::InvalidInput)
        );
    }
    assert_eq!(
        a.try_reserve(SLOW, 0..1, Instant::now()).err(),
        Some(Error::TimedOut)
    );
    assert_eq!(h.window_usage(), WindowUsage::default());
    let mut req = a.try_reserve(SLOW, 3..9, deadline()).unwrap();
    assert_eq!(req.transfer(20, |_| Ok(2)).await.unwrap(), 2);
    assert_eq!(req.remaining(), 5..9);
    assert_eq!(req.transfer(20, Ok).await.unwrap(), 4);
    assert_eq!(
        req.transfer(1, Ok).await.unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    for range in [0..4, 4..6, 8..10, 3..9] {
        assert_eq!(
            a.try_reserve(FAST, range, deadline()).err(),
            Some(Error::Conflict)
        );
    }
    assert_eq!(
        h.window_usage(),
        WindowUsage {
            requests: 0,
            bytes: 6,
            waiting: 0
        }
    );
    drop(a.try_reserve(SLOW, 0..3, deadline()).unwrap());
    drop(req);
    drop(a.try_reserve(FAST, 3..9, deadline()).unwrap());
    h.verified(&a, 3..9).await.unwrap();
    let up = h.upload_ready(id, 3..9).await.unwrap();
    assert_eq!(
        up.try_reserve(SLOW, 2..6, deadline()).err(),
        Some(Error::InvalidInput)
    );
    drop((a, up));
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn slow_disk_retains_buffers_to_low_watermark_and_other_protocols_advance() {
    let (h, w) = EngineHandle::start(config()).unwrap();
    let bt = h.download_ready(add(&h, Bt).await).await.unwrap();
    let ed = h.download_ready(add(&h, Ed2k).await).await.unwrap();
    let http = h.download_ready(add(&h, Http).await).await.unwrap();
    let mut writes = Vec::new();
    for range in [0..4, 4..7, 7..10] {
        let mut r = bt.try_reserve(SLOW, range, deadline()).unwrap();
        r.transfer(10, Ok).await.unwrap();
        writes.push(r);
    }
    assert_eq!(h.window_usage().requests, 0);
    assert!(h.disk_usage(SLOW).throttled);
    let pending = tokio::spawn(async move { bt.reserve(SLOW, 10..12, deadline()).await });
    yield_now().await;
    assert_eq!(h.window_usage().waiting, 1);
    let mut a = ed.reserve(FAST, 0..3, deadline()).await.unwrap();
    let mut b = http.reserve(FAST, 0..3, deadline()).await.unwrap();
    assert_eq!(h.window_usage().bytes, 16);
    assert_eq!(
        http.try_reserve(FAST, 3..4, deadline()).err(),
        Some(Error::Busy)
    );
    assert_eq!(h.disk_usage(FAST).jobs, 2);
    let g = h.bandwidth();
    g.set_limit(
        Scope::Direction(Download),
        Limit::Rate {
            bytes_per_second: 1.try_into().unwrap(),
            burst: 1.try_into().unwrap(),
        },
    );
    let start = Instant::now();
    let (x, y) = tokio::join!(a.transfer(3, Ok), b.transfer(3, Ok));
    assert_eq!((x.unwrap(), y.unwrap()), (1, 1));
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert_eq!(g.usage(Scope::Direction(Download)).transferred, 12);
    drop(writes.remove(0));
    yield_now().await;
    assert_eq!(h.disk_usage(SLOW).bytes, 6);
    assert!(h.disk_usage(SLOW).throttled);
    assert!(!pending.is_finished());
    drop(writes.remove(0));
    let new = pending.await.unwrap().unwrap();
    assert!(!h.disk_usage(SLOW).throttled);
    assert_eq!(h.disk_usage(SLOW).bytes, 5);
    drop((writes, new, ed, http, a, b));
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn pause_drains_queued_requests_and_waits_for_last_disk_user() {
    let (h, w) = EngineHandle::start(config()).unwrap();
    let id = add(&h, Bt).await;
    let bt = h.download_ready(id).await.unwrap();
    let mut buffer = bt.try_reserve(SLOW, 0..10, deadline()).unwrap();
    buffer.transfer(10, Ok).await.unwrap();
    let queued = tokio::spawn(async move { bt.reserve(SLOW, 10..11, deadline()).await });
    yield_now().await;
    let pause = h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    assert_eq!(queued.await.unwrap().err(), Some(Error::Stale));
    assert_eq!(pause.phase(), Phase::Draining);
    assert_eq!(
        h.window_usage(),
        WindowUsage {
            requests: 0,
            bytes: 10,
            waiting: 0
        }
    );
    drop(buffer);
    pause.wait().await.unwrap();
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn blocked_and_timed_out_requests_never_execute_io_or_poison_successors() {
    let (h, w) = EngineHandle::start(config()).unwrap();
    let id = add(&h, Ed2k).await;
    let peer = PeerId(1.try_into().unwrap());
    let g = h.bandwidth();
    let cap = Scope::Peer(Ed2k, peer, Download);
    let ed = h.download_ready(id).await.unwrap().with_peer(peer);
    g.set_limit(cap, Limit::Blocked);
    assert_eq!(
        ed.try_reserve(SLOW, 0..2, deadline()).err(),
        Some(Error::Blocked)
    );
    g.set_limit(cap, Limit::Unlimited);
    let mut r = ed
        .try_reserve(SLOW, 0..10, Instant::now() + Duration::from_secs(5))
        .unwrap();
    let pending = ed.reserve(SLOW, 10..11, Instant::now() + Duration::from_secs(1));
    assert_eq!(pending.await.err(), Some(Error::TimedOut));
    assert_eq!(h.window_usage().waiting, 0);
    g.set_limit(cap, Limit::Blocked);
    assert_eq!(r.check_start(), Err(Error::Blocked));
    assert_eq!(
        r.transfer(3, |_| panic!()).await.unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    drop(r);
    g.set_limit(cap, Limit::Unlimited);
    drop(ed.reserve(SLOW, 0..10, deadline()).await.unwrap());
    assert_eq!(g.usage(Scope::Combined).transferred, 0);
    drop(ed);
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn single_connection_priority_survives_one_byte_grants() {
    let (h, w) = EngineHandle::start(config()).unwrap();
    let id = add(&h, Bt).await;
    let bt = h.download_ready(id).await.unwrap();
    let http = h.download_ready(add(&h, Http).await).await.unwrap();
    h.submit(Command::Priority(id, 1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.bandwidth().set_limit(
        Scope::Direction(Download),
        Limit::Rate {
            bytes_per_second: 1.try_into().unwrap(),
            burst: 1.try_into().unwrap(),
        },
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut jobs = Vec::new();
    for (lease, disk, protocol) in [(bt, SLOW, Bt), (http, FAST, Http)] {
        let mut r = lease.try_reserve(disk, 0..8, deadline()).unwrap();
        let tx = tx.clone();
        jobs.push(tokio::spawn(async move {
            while !r.remaining().is_empty() {
                r.transfer(8, |n| {
                    assert_eq!(n, 1);
                    tx.send(protocol).unwrap();
                    Ok(n)
                })
                .await
                .unwrap();
            }
        }));
        yield_now().await;
    }
    for job in jobs {
        job.await.unwrap();
    }
    let mut first = Vec::new();
    for _ in 0..9 {
        first.push(rx.recv().await.unwrap());
    }
    assert_eq!(first, [Bt, Bt, Http, Bt, Bt, Http, Bt, Bt, Http]);
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn many_peers_cannot_multiply_task_window_and_cancelled_waiters_leave_no_entries() {
    let (h, w) = EngineHandle::start(config()).unwrap();
    let id = add(&h, Bt).await;
    let bt = h.download_ready(id).await.unwrap();
    let http = h.download_ready(add(&h, Http).await).await.unwrap();
    let mut requests = Vec::new();
    for i in 0..100 {
        let peer = PeerId((i + 1).try_into().unwrap());
        let r = bt
            .clone()
            .with_peer(peer)
            .try_reserve(FAST, i..i + 1, deadline());
        if i < 3 {
            requests.push(r.unwrap());
        } else {
            assert_eq!(r.err(), Some(Error::Busy));
        }
    }
    assert_eq!(h.window_usage().requests, 3);
    let mut last = http.try_reserve(FAST, 0..1, deadline()).unwrap();
    let queued = tokio::spawn(async move { bt.reserve(SLOW, 100..101, deadline()).await });
    yield_now().await;
    assert_eq!(h.window_usage().waiting, 1);
    queued.abort();
    assert!(queued.await.err().unwrap().is_cancelled());
    assert_eq!(h.window_usage().waiting, 0);
    assert_eq!(last.transfer(1, Ok).await.unwrap(), 1);
    drop((last, requests, http));
    finish(h, w).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_drivers_refund_every_window_before_pause_finishes() {
    let mut cfg = config();
    cfg.queue_capacity = 128.try_into().unwrap();
    let (h, w) = EngineHandle::start(cfg).unwrap();
    let mut drivers = tokio::task::JoinSet::new();
    let mut ids = Vec::new();
    for (protocol, disk) in [(Bt, SLOW), (Http, FAST), (Ed2k, FAST)] {
        let id = add(&h, protocol).await;
        ids.push(id);
        let lease = h.download_ready(id).await.unwrap();
        for i in 0..32u64 {
            let driver = lease.clone().with_peer(PeerId((i + 1).try_into().unwrap()));
            drivers.spawn(async move {
                let mut request = driver
                    .reserve(disk, 4 * i..4 * i + 4, deadline())
                    .await
                    .unwrap();
                while !request.remaining().is_empty() {
                    request.transfer(4, |n| Ok(n.min(1))).await.unwrap();
                    yield_now().await;
                }
            });
        }
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(driver) = drivers.join_next().await {
            driver.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(h.bandwidth().usage(Scope::Combined).transferred, 3 * 32 * 4);
    assert_eq!(h.window_usage(), WindowUsage::default());
    let mut buffers = Vec::new();
    for id in ids {
        let d = h.download_ready(id).await.unwrap();
        buffers.push(d.try_reserve(SLOW, 200..201, deadline()).unwrap());
    }
    let pause = h.submit(Command::Pause(Target::All)).await.unwrap();
    for buffer in &buffers {
        buffer.cancelled().await;
    }
    assert_eq!(h.active().await.unwrap().downloads, 3);
    assert_eq!(pause.phase(), Phase::Draining);
    for buffer in buffers {
        drivers.spawn(async move { drop(buffer) });
    }
    tokio::time::timeout(Duration::from_secs(10), pause.wait())
        .await
        .unwrap()
        .unwrap();
    while let Some(driver) = drivers.join_next().await {
        driver.unwrap();
    }
    assert_eq!(h.active().await.unwrap().downloads, 0);
    finish(h, w).await;
}
