//! 通过公开控制接口驱动三协议。测试用回执或消息顺序作为屏障，不依赖真实时间。
use download_kernel::{
    Download, EngineHandle, Error,
    Protocol::{self as Wire, *},
    Share, TaskId, TaskKey,
    controller::{Command::*, Config, Outcome, Phase, Slots, Target::*},
    transfer::{DiskId, WindowConfig},
};
#[path = "common/pending.rs"]
mod pending;
#[path = "controller/withdrawal.rs"]
mod withdrawal;
use pending::pending;
use std::time::Duration;
use tokio::{task::JoinHandle, time::timeout};

fn windows() -> WindowConfig {
    WindowConfig {
        requests: 16,
        task_requests: 8,
        bytes: 256,
        disk_jobs: 16,
        disk_high: 128,
        disk_low: 32,
    }
}

fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(10)
}

fn start(downloads: usize, uploads: usize) -> (EngineHandle, JoinHandle<()>) {
    EngineHandle::start(Config {
        slots: Slots { downloads, uploads },
        windows: windows(),
        queue_capacity: 32.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    })
    .unwrap()
}

async fn finish(handle: EngineHandle, worker: JoinHandle<()>) {
    handle.close().await.unwrap();
    timeout(Duration::from_secs(1), worker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(handle.active().await, Err(Error::Closed));
}

fn add(protocol: Wire, tag: &str) -> download_kernel::controller::Command {
    Add {
        key: TaskKey {
            protocol,
            fingerprint: tag.into(),
            destination: "fixture".into(),
        },
        size: 10,
        paused: false,
    }
}

async fn task(handle: &EngineHandle, protocol: Wire, tag: &str) -> TaskId {
    let Outcome::Added(id) = handle
        .submit(add(protocol, tag))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap()
    else {
        panic!("添加未返回实例")
    };
    id
}

#[tokio::test]
async fn saturated_queue_reclaims_cancelled_waiter_and_still_accepts_commands() {
    let (h, w) = EngineHandle::start(Config {
        windows: windows(),
        slots: Slots {
            downloads: 0,
            uploads: 0,
        },
        queue_capacity: 1.try_into().unwrap(),
        completed_history: 2.try_into().unwrap(),
    })
    .unwrap();
    let id = task(&h, Http, "first").await;
    let next = task(&h, Bt, "next").await;
    let mut waiter = Box::pin(h.download_ready(id));
    pending(waiter.as_mut()).await;
    assert_eq!(h.download_ready(next).await.err(), Some(Error::Busy));
    drop(waiter);
    let mut replacement = Box::pin(h.download_ready(next));
    pending(replacement.as_mut()).await;
    h.submit(SetSlots(Slots {
        downloads: 1,
        uploads: 0,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let lease = replacement.await.unwrap();
    let mut blocked = Box::pin(h.download_ready(id));
    pending(blocked.as_mut()).await;
    h.close().await.unwrap();
    assert_eq!(blocked.await.err(), Some(Error::Closed));
    lease.cancelled().await;
    drop(lease);
    w.await.unwrap();
}

#[tokio::test]
async fn queued_uploads_rotate_between_tasks_before_serving_the_same_task_again() {
    let (h, w) = start(2, 1);
    let bt = task(&h, Bt, "b").await;
    let ed = task(&h, Ed2k, "e").await;
    for id in [bt, ed] {
        let download = h.download_ready(id).await.unwrap();
        h.verified(&download, 0..10).await.unwrap();
    }
    let current = h.upload_ready(bt, 0..2).await.unwrap();
    let mut first = Box::pin(h.upload_ready(bt, 2..4));
    let mut second = Box::pin(h.upload_ready(bt, 4..6));
    let mut other = Box::pin(h.upload_ready(ed, 0..2));
    pending(first.as_mut()).await;
    pending(second.as_mut()).await;
    pending(other.as_mut()).await;
    // 查询可跨过尚未受理的变更。用同一命令通道的原值设置确认三个等待者都已入队。
    h.submit(SetSlots(Slots {
        downloads: 2,
        uploads: 1,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    assert_eq!(h.active().await.unwrap().uploads, 1);
    drop(current);
    let served = timeout(Duration::from_secs(1), other)
        .await
        .unwrap()
        .unwrap();
    pending(first.as_mut()).await;
    drop(served);
    drop(first.await.unwrap());
    drop(second.await.unwrap());
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn management_diagnostics_follow_the_shared_queue_and_hot_changes() {
    use download_kernel::{Direction::Download as Down, Limit, Scope, Usage};
    let (h, w) = start(3, 1);
    let m = h.management();
    let mut windows = Vec::new();
    for protocol in [Http, Bt, Ed2k] {
        let id = task(&h, protocol, "same").await;
        let run = h.download_ready(id).await.unwrap();
        windows.push((id, run.try_reserve(DiskId(1), 0..4, deadline()).unwrap()));
    }
    let global = Scope::Combined;
    let cmd = |expected, limit| SetLimit {
        scope: global,
        expected,
        limit,
    };
    let stop = m.submit(cmd(None, Limit::Blocked)).await.unwrap();
    stop.wait().await.unwrap();
    let first = windows[0].0;
    {
        let transfer = windows[0].1.transfer(4, |_| Ok(1));
        tokio::pin!(transfer);
        pending(transfer.as_mut()).await;
        let session = m.session().await.unwrap();
        assert_eq!((session.active.downloads, session.windows.requests), (3, 3));
        let report = m.traffic(first, Down, None).await.unwrap();
        assert!(report.blocked());
        assert!(
            report
                .layers
                .iter()
                .all(|v| v.waiting == 1 && v.usage == Usage::default())
        );
        let rate = Limit::Rate {
            bytes_per_second: 8.try_into().unwrap(),
            burst: 8.try_into().unwrap(),
        };
        m.submit(cmd(Some(stop.id()), rate))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        pending(transfer.as_mut()).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(transfer.await.unwrap(), 1);
    }
    let after = m.limit(global).await.unwrap();
    assert_eq!(
        (after.usage.transferred, after.usage.refunded, after.waiting),
        (1, 3, 0)
    );
    assert_eq!(windows[1].1.transfer(4, Ok).await.unwrap(), 4);
    assert_eq!(windows[2].1.transfer(4, Ok).await.unwrap(), 3);
    let used = m.limit(global).await.unwrap().usage;
    assert_eq!((used.transferred, used.held, used.refunded), (8, 0, 3));
    for ((id, _), count) in windows.iter().zip([1, 4, 3]) {
        let report = m.traffic(*id, Down, None).await.unwrap();
        assert!(!report.blocked());
        assert_eq!(report.layers[0].usage, used);
        assert_eq!(report.layers[3].usage.transferred, count);
    }
    drop(windows);
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn priority_controls_actual_bytes_per_turn_including_short_io() {
    use download_kernel::{Direction, Limit, Scope};
    let (h, w) = start(2, 0);
    let mut large = add(Bt, "first");
    if let Add { size, .. } = &mut large {
        *size = 50;
    }
    let Outcome::Added(a) = h.submit(large).await.unwrap().wait().await.unwrap() else {
        panic!()
    };
    let b = task(&h, Bt, "second").await;
    let first = h.download_ready(a).await.unwrap();
    let other = h.download_ready(b).await.unwrap();
    let scope = Scope::Direction(Direction::Download);
    h.bandwidth().set_limit(
        scope,
        Limit::Rate {
            bytes_per_second: 1.try_into().unwrap(),
            burst: 1.try_into().unwrap(),
        },
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut joins = Vec::new();
    for i in 0..6 {
        let (run, offset) = if i == 5 { (&other, 0) } else { (&first, i * 4) };
        let mut request = run
            .try_reserve(DiskId(1), offset..offset + 4, deadline())
            .unwrap();
        let tx = tx.clone();
        joins.push(tokio::spawn(async move {
            request
                .transfer(4, |grant| {
                    let used = if i == 0 { 1 } else { grant };
                    tx.send((i, used)).unwrap();
                    Ok(used)
                })
                .await
                .unwrap()
        }));
        tokio::task::yield_now().await;
    }
    h.submit(Priority(a, 1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.bandwidth().set_limit(scope, Limit::Unlimited);
    for join in joins {
        join.await.unwrap();
    }
    // 两份基础额度共 8 个字节，首个连接短读，其余连接可使用剩下的 7 个。
    for expected in [(0, 1), (1, 4), (2, 3), (5, 4), (3, 4), (4, 4)] {
        assert_eq!(rx.recv().await, Some(expected));
    }
    assert_eq!(h.bandwidth().usage(scope).held, 0);
    drop((first, other));
    finish(h, w).await;
}

#[tokio::test]
async fn three_drivers_download_and_share_independently() {
    let (h, w) = start(2, 1);
    let http = task(&h, Http, "http").await;
    let bt = task(&h, Bt, "bt").await;
    let ed = task(&h, Ed2k, "ed").await;
    // ED2K 等待远端名额时不申请下载，HTTP 和 BT 可用满两个名额。
    let h1 = h.download_ready(http).await.unwrap();
    let h2 = h.download_ready(http).await.unwrap();
    let b = h.download_ready(bt).await.unwrap();
    assert_eq!(h.active().await.unwrap().downloads, 2);
    assert_eq!(
        h.upload_ready(http, 0..1).await.err(),
        Some(Error::Unsupported)
    );
    h.verified(&b, 0..10).await.unwrap();
    let bu = h.upload_ready(bt, 0..5).await.unwrap();
    let mut waiting = Box::pin(h.download_ready(ed));
    pending(waiting.as_mut()).await;
    drop(h1);
    assert_eq!(
        h.active().await.unwrap(),
        Slots {
            downloads: 2,
            uploads: 1
        }
    );
    assert_eq!(
        h.snapshot(ed).await.unwrap().task.download,
        Download::Queued
    );
    drop(h2);
    let d = waiting.await.unwrap();
    h.verified(&d, 0..5).await.unwrap();
    let mut next = Box::pin(h.upload_ready(ed, 0..3));
    pending(next.as_mut()).await;
    h.complete(&b).await.unwrap();
    assert!(!bu.is_cancelled());
    drop(b);
    assert_eq!(
        h.active().await.unwrap(),
        Slots {
            downloads: 1,
            uploads: 1
        }
    );
    assert_eq!(h.snapshot(ed).await.unwrap().task.share, Share::Available);
    drop(bu);
    let eu = next.await.unwrap();
    let mut request = eu.try_reserve(DiskId(1), 0..3, deadline()).unwrap();
    assert_eq!(request.transfer(5, Ok).await.unwrap(), 3);
    drop(request);
    drop((d, eu));
    finish(h, w).await;
}

#[tokio::test]
async fn pause_resume_waits_for_both_directions_without_stalling_other_tasks() {
    let (h, w) = start(2, 1);
    let id = task(&h, Bt, "b").await;
    let down = h.download_ready(id).await.unwrap();
    h.verified(&down, 0..8).await.unwrap();
    let up = h.upload_ready(id, 0..1).await.unwrap();
    let pause = h.submit(Pause(Task(id))).await.unwrap();
    let resume = h.submit(Resume(Task(id))).await.unwrap();
    down.cancelled().await;
    up.cancelled().await;
    assert_eq!(pause.phase(), Phase::Draining);
    assert_eq!(resume.phase(), Phase::Accepted);
    assert_eq!(h.verified(&down, 8..10).await, Err(Error::Stale));
    assert_eq!(h.complete(&down).await, Err(Error::Stale));
    drop(down);
    let web = task(&h, Http, "unrelated").await;
    let other = h.download_ready(web).await.unwrap();
    assert_eq!(pause.phase(), Phase::Draining);
    drop(up);
    assert_eq!(resume.wait().await, Ok(Outcome::Applied));
    assert_eq!(pause.wait().await, Ok(Outcome::Applied));
    let view = h.snapshot(id).await.unwrap();
    assert!(!view.task.paused);
    assert_eq!(view.task.verified, 8);
    drop((other, h.download_ready(id).await.unwrap()));
    finish(h, w).await;
}

#[tokio::test]
async fn delete_retry_and_receipt_timeout_never_resurrect_an_instance() {
    let (h, w) = start(1, 1);
    let id = task(&h, Ed2k, "same").await;
    let down = h.download_ready(id).await.unwrap();
    let remove = h.submit(Remove(id)).await.unwrap();
    let op = remove.id();
    down.cancelled().await;
    assert!(timeout(Duration::ZERO, remove.wait()).await.is_err());
    drop(remove);
    let second = h.retry(op, Remove(id)).await.unwrap();
    assert_eq!(second.id(), op);
    assert_eq!(second.phase(), Phase::Draining);
    assert_eq!(
        h.retry(op, Resume(Task(id))).await.err(),
        Some(Error::Conflict)
    );
    assert_eq!(
        h.submit(add(Ed2k, "same")).await.unwrap().wait().await,
        Err(Error::Deleting)
    );
    assert_eq!(h.verified(&down, 0..1).await, Err(Error::Stale));
    drop(down);
    second.wait().await.unwrap();
    let new_id = task(&h, Ed2k, "same").await;
    assert_ne!(id, new_id);
    h.retry(op, Remove(id)).await.unwrap().wait().await.unwrap();
    assert_eq!(h.snapshot(new_id).await.unwrap().task.verified, 0);
    assert_eq!(h.snapshot(id).await, Err(Error::Missing));
    finish(h, w).await;
}

#[tokio::test]
async fn gates_are_independent_and_apply_to_future_tasks() {
    let (h, w) = start(2, 2);
    let b = task(&h, Bt, "x").await;
    let d = h.download_ready(b).await.unwrap();
    let pause = h.submit(Pause(Protocol(Bt))).await.unwrap();
    d.cancelled().await;
    assert_eq!(pause.phase(), Phase::Draining);
    drop(d);
    pause.wait().await.unwrap();
    h.submit(Pause(Task(b)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.submit(Pause(All)).await.unwrap().wait().await.unwrap();
    let b2 = task(&h, Bt, "y").await;
    let a = task(&h, Http, "h").await;
    assert_eq!(h.download_ready(a).await.err(), Some(Error::Paused));
    h.submit(Resume(All)).await.unwrap().wait().await.unwrap();
    let active = h.download_ready(a).await.unwrap();
    assert_eq!(h.download_ready(b2).await.err(), Some(Error::Paused));
    assert!(h.snapshot(b2).await.unwrap().protocol_paused);
    h.submit(Resume(Protocol(Bt)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(h.download_ready(b).await.err(), Some(Error::Paused));
    drop((active, h.download_ready(b2).await.unwrap()));
    finish(h, w).await;
}

#[tokio::test]
async fn priority_and_reduced_limits_apply_on_the_next_admission() {
    let (h, w) = start(1, 1);
    let first = task(&h, Http, "1").await;
    let second = task(&h, Bt, "2").await;
    let third = task(&h, Ed2k, "3").await;
    let active = h.download_ready(first).await.unwrap();
    let mut a = Box::pin(h.download_ready(second));
    let mut b = Box::pin(h.download_ready(third));
    pending(a.as_mut()).await;
    pending(b.as_mut()).await;
    h.submit(Priority(third, 5))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.submit(SetSlots(Slots {
        downloads: 0,
        uploads: 1,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    assert!(!active.is_cancelled());
    drop(active);
    assert_eq!(h.active().await.unwrap().downloads, 0);
    h.submit(SetSlots(Slots {
        downloads: 1,
        uploads: 1,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let winner = b.await.unwrap();
    assert_eq!(
        h.snapshot(second).await.unwrap().task.download,
        Download::Queued
    );
    drop(winner);
    drop(a.await.unwrap());
    finish(h, w).await;
}

#[tokio::test]
async fn stop_sharing_withdraws_queued_uploads_and_waits_only_for_active_upload() {
    let (h, w) = start(1, 1);
    let id = task(&h, Ed2k, "x").await;
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..5).await.unwrap();
    let u = h.upload_ready(id, 0..1).await.unwrap();
    let mut queued = Box::pin(h.upload_ready(id, 1..2));
    pending(queued.as_mut()).await;
    let stop = h.submit(Sharing(id, false)).await.unwrap();
    assert_eq!(queued.await.err(), Some(Error::SharingStopped));
    assert_eq!(stop.phase(), Phase::Draining);
    drop(u);
    stop.wait().await.unwrap();
    assert!(!d.is_cancelled());
    assert_eq!(h.snapshot(id).await.unwrap().task.share, Share::Stopped);
    drop(d);
    finish(h, w).await;
}

#[tokio::test]
async fn global_sharing_drains_uploads_and_keeps_task_intent_and_downloads() {
    let (h, worker) = start(1, 1);
    let bt = task(&h, Bt, "bt").await;
    let ed = task(&h, Ed2k, "ed").await;
    let d = h.download_ready(bt).await.unwrap();
    h.verified(&d, 0..4).await.unwrap();
    let up = h.upload_ready(bt, 0..1).await.unwrap();
    let mut queued = Box::pin(h.upload_ready(bt, 1..2));
    pending(queued.as_mut()).await;
    let stop = h.submit(GlobalSharing(false)).await.unwrap();
    assert_eq!(queued.await.err(), Some(Error::SharingStopped));
    assert_eq!(stop.phase(), Phase::Draining);
    assert!(up.is_cancelled());
    drop(up);
    stop.wait().await.unwrap();
    assert!(!d.is_cancelled());
    assert!(!h.management().session().await.unwrap().sharing_enabled);
    let added = task(&h, Ed2k, "new").await;
    for id in [bt, ed, added] {
        let snapshot = h.snapshot(id).await.unwrap().task;
        assert_eq!(snapshot.share, Share::Stopped);
        assert!(!snapshot.manual_stop);
    }
    h.submit(Sharing(ed, false))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.submit(Sharing(bt, true))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        h.upload_ready(bt, 0..1).await.err(),
        Some(Error::SharingStopped)
    );
    h.submit(GlobalSharing(true))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(h.snapshot(ed).await.unwrap().task.share, Share::Stopped);
    assert_eq!(h.snapshot(added).await.unwrap().task.share, Share::Waiting);
    drop(h.upload_ready(bt, 0..1).await.unwrap());
    drop(d);
    finish(h, worker).await;
}

#[tokio::test]
async fn expired_operation_never_reexecutes_and_retained_receipt_is_stable() {
    let (h, w) = start(1, 1);
    let old = h.submit(add(Bt, "first")).await.unwrap();
    let original = old.wait().await.unwrap();
    for _ in 0..10 {
        h.submit(Resume(All)).await.unwrap().wait().await.unwrap();
    }
    assert_eq!(
        h.operation(old.id()).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(
        h.retry(old.id(), add(Bt, "first")).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(old.wait().await.unwrap(), original);
    finish(h, w).await;
}

#[tokio::test]
async fn close_cancels_work_and_waits_for_final_lease() {
    let (h, w) = start(1, 1);
    let id = task(&h, Bt, "x").await;
    let lease = h.download_ready(id).await.unwrap();
    h.close().await.unwrap();
    lease.cancelled().await;
    assert!(!w.is_finished());
    drop(lease);
    w.await.unwrap();
    assert_eq!(h.snapshot(id).await, Err(Error::Closed));
}

#[tokio::test(start_paused = true)]
async fn timed_sharing_reacts_to_limit_changes_without_terminating_the_upload() {
    use download_kernel::{
        Direction::{Download as Down, Upload as Up},
        Limit, Scope, SharePolicy,
    };
    use tokio::time::advance;
    let (h, w) = start(1, 1);
    let m = h.management();
    let id = task(&h, Ed2k, "timer").await;
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..10).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    let up = h.upload_ready(id, 0..4).await.unwrap();
    let seconds = |n: u64| Policy(id, SharePolicy::Seconds(n.try_into().unwrap()));
    m.submit(seconds(6)).await.unwrap().wait().await.unwrap();
    advance(Duration::from_secs(1)).await;
    for scope in [
        Scope::Task(id, Up),
        Scope::Protocol(Ed2k, Up),
        Scope::Direction(Up),
        Scope::Combined,
    ] {
        let block = m
            .submit(SetLimit {
                scope,
                expected: None,
                limit: Limit::Blocked,
            })
            .await
            .unwrap();
        block.wait().await.unwrap();
        advance(Duration::from_secs(20)).await;
        assert_eq!(
            m.snapshot(id).await.unwrap().task.served,
            Duration::from_secs(1)
        );
        assert!(!up.is_cancelled());
        assert!(up.is_blocked());
        m.submit(SetLimit {
            scope,
            expected: Some(block.id()),
            limit: Limit::Unlimited,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    }
    drop(up);
    m.submit(SetSlots(Slots {
        downloads: 1,
        uploads: 0,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    advance(Duration::from_secs(20)).await;
    m.submit(SetSlots(Slots {
        downloads: 1,
        uploads: 1,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let up = h.upload_ready(id, 0..4).await.unwrap();
    assert!(!up.is_cancelled());
    m.submit(SetLimit {
        scope: Scope::Direction(Down),
        expected: None,
        limit: Limit::Blocked,
    })
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    advance(Duration::from_secs(2)).await;
    assert_eq!(
        m.snapshot(id).await.unwrap().task.served,
        Duration::from_secs(3)
    );
    // 缩短时长要立即重算下一次截止时间，即使对端没有继续发包。
    m.submit(seconds(4)).await.unwrap().wait().await.unwrap();
    advance(Duration::from_secs(1)).await;
    timeout(Duration::from_millis(20), up.cancelled())
        .await
        .unwrap();
    drop(up);
    assert_eq!(
        m.snapshot(id).await.unwrap().task.share,
        Share::TargetReached
    );
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn service_time_excludes_downloading_gates_manual_stop_and_offline() {
    use download_kernel::SharePolicy;
    use tokio::time::advance;
    let (h, w) = start(1, 1);
    let id = task(&h, Bt, "clock").await;
    h.submit(Policy(id, SharePolicy::Seconds(5.try_into().unwrap())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..10).await.unwrap();
    advance(Duration::from_secs(90)).await;
    assert_eq!(h.snapshot(id).await.unwrap().task.served, Duration::ZERO);
    h.complete(&d).await.unwrap();
    drop(d);
    advance(Duration::from_secs(2)).await;
    for (pause, resume) in [
        (Pause(All), Resume(All)),
        (Pause(Task(id)), Resume(Task(id))),
        (Pause(Protocol(Bt)), Resume(Protocol(Bt))),
        (Sharing(id, false), Sharing(id, true)),
        (GlobalSharing(false), GlobalSharing(true)),
    ] {
        h.submit(pause).await.unwrap().wait().await.unwrap();
        advance(Duration::from_secs(30)).await;
        h.submit(resume).await.unwrap().wait().await.unwrap();
    }
    h.set_online(false).await.unwrap();
    advance(Duration::from_secs(30)).await;
    assert_eq!(
        h.snapshot(id).await.unwrap().task.served,
        Duration::from_secs(2)
    );
    h.set_online(true).await.unwrap();
    let u = h.upload_ready(id, 0..3).await.unwrap();
    advance(Duration::from_secs(3)).await;
    u.cancelled().await;
    drop(u);
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!(t.share, Share::TargetReached);
    assert_eq!(t.served, Duration::from_secs(5));
    assert_eq!(t.download, Download::Completed);
    finish(h, w).await;
}

/// 时钟由测试推进。先让控制器处理到期的采样，再读任务快照。
async fn tick_rates() {
    tokio::time::advance(Duration::from_millis(500)).await;
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn rates_follow_actual_bytes_for_all_protocols_and_decay_without_io() {
    let (h, w) = start(3, 1);
    let mut leases = Vec::new();
    for protocol in [Http, Bt, Ed2k] {
        let id = task(&h, protocol, "speed").await;
        let lease = h.download_ready(id).await.unwrap();
        let mut request = lease.try_reserve(DiskId(1), 0..8, deadline()).unwrap();
        request.transfer(8, Ok).await.unwrap();
        leases.push((id, lease));
    }
    for expected in [16, 8, 5, 4, 0] {
        tick_rates().await;
        for (id, _) in &leases {
            let view = h.snapshot(*id).await.unwrap();
            assert_eq!(view.rates.download_rate, expected);
            assert_eq!(view.rates.max_download_rate, 16);
            assert_eq!(view.rates.upload_rate, 0);
            let data = h.management().task_metrics(*id).await.unwrap();
            assert_eq!(data.total_download, 8);
            assert_eq!(data.total_done, 0);
            assert_eq!(data.speed_history.last().unwrap().download, expected);
        }
    }
    drop(leases);
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn rates_do_not_inflate_peaks_when_tasks_start_just_before_a_tick() {
    let (h, w) = start(2, 0);
    let a = task(&h, Http, "early").await;
    let b = task(&h, Http, "late").await;
    let first = h.download_ready(a).await.unwrap();
    tokio::time::advance(Duration::from_millis(499)).await;
    let second = h.download_ready(b).await.unwrap();
    second
        .try_reserve(DiskId(1), 0..10, deadline())
        .unwrap()
        .transfer(10, Ok)
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(h.snapshot(b).await.unwrap().rates.max_download_rate, 0);
    tick_rates().await;
    let rates = h.snapshot(b).await.unwrap().rates;
    assert_eq!(rates.download_rate, 19); // 10 字节 / 501 毫秒，向下取整。
    assert_eq!(rates.max_download_rate, rates.download_rate);
    drop((first, second));
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn rates_share_one_window_across_http_peers_and_restart_after_pause() {
    let (h, w) = start(1, 0);
    let id = task(&h, Http, "split").await;
    let first = h.download_ready(id).await.unwrap();
    first
        .try_reserve(DiskId(1), 0..4, deadline())
        .unwrap()
        .transfer(4, Ok)
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(250)).await;
    let second = h.download_ready(id).await.unwrap();
    second
        .try_reserve(DiskId(1), 4..10, deadline())
        .unwrap()
        .transfer(6, Ok)
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(250)).await;
    tokio::task::yield_now().await;
    assert_eq!(h.snapshot(id).await.unwrap().rates.download_rate, 20);
    drop((first, second));
    h.submit(Pause(Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().rates.download_rate, 0);
    tokio::time::advance(Duration::from_secs(60)).await;
    h.submit(Resume(Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let next = h.download_ready(id).await.unwrap();
    next.try_reserve(DiskId(1), 0..2, deadline())
        .unwrap()
        .transfer(2, Ok)
        .await
        .unwrap();
    tick_rates().await;
    let view = h.snapshot(id).await.unwrap();
    assert_eq!(view.rates.download_rate, 4);
    assert_eq!(view.rates.max_download_rate, 20);
    let data = h.management().task_metrics(id).await.unwrap();
    assert_eq!(data.total_download, 12);
    assert_eq!(data.download_duration_ms, 1000);
    drop(next);
    finish(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn rates_finish_short_download_but_continue_upload() {
    for protocol in [Bt, Ed2k] {
        let (h, w) = start(1, 1);
        let id = task(&h, protocol, "short").await;
        let down = h.download_ready(id).await.unwrap();
        down.try_reserve(DiskId(1), 0..10, deadline())
            .unwrap()
            .transfer(10, Ok)
            .await
            .unwrap();
        h.verified(&down, 0..10).await.unwrap();
        let up = h.upload_ready(id, 0..10).await.unwrap();
        let mut window = up.try_reserve(DiskId(1), 0..10, deadline()).unwrap();
        window.transfer(4, Ok).await.unwrap();
        tokio::time::advance(Duration::from_millis(250)).await;
        h.complete(&down).await.unwrap();
        drop(down);
        let done = h.snapshot(id).await.unwrap();
        assert_eq!(done.rates.download_rate, 0);
        assert_eq!(done.rates.max_download_rate, 40);
        window.transfer(6, Ok).await.unwrap();
        tokio::time::advance(Duration::from_millis(250)).await;
        tokio::task::yield_now().await;
        let sharing = h.snapshot(id).await.unwrap();
        assert_eq!(sharing.rates.upload_rate, 20);
        assert_eq!(sharing.rates.download_rate, 0);
        let data = h.management().task_metrics(id).await.unwrap();
        assert_eq!((data.total_download, data.total_upload), (10, 10));
        assert_eq!(data.speed_history.first().unwrap().download, 40);
        assert_eq!(data.speed_history.last().unwrap().upload, 20);
        drop((window, up));
        h.submit(Sharing(id, false))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(h.snapshot(id).await.unwrap().rates.upload_rate, 0);
        finish(h, w).await;
    }
}
