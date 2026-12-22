//! 使用队列内的查询作为屏障，检查撤权时仍在途的请求、旧回执与克隆。
use super::*;
use download_kernel::{Direction, Limit, Scope};

#[tokio::test]
async fn pause_and_remove_revoke_both_directions_and_cancel_queued_work_before_acknowledging() {
    let (h, w) = start(1, 1);
    for (name, deleting) in [("pause", false), ("remove", true)] {
        let id = task(&h, Bt, name).await;
        let down = h.download_ready(id).await.unwrap();
        h.verified(&down, 0..5).await.unwrap();
        let up = h.upload_ready(id, 0..2).await.unwrap();
        let mut waiting = Box::pin(h.upload_ready(id, 2..5));
        pending(waiting.as_mut()).await;
        let (command, denied) = if deleting {
            (Remove(id), Error::Deleting)
        } else {
            (Pause(Task(id)), Error::Paused)
        };
        let receipt = h.submit(command).await.unwrap();
        down.cancelled().await;
        up.cancelled().await;
        assert_eq!(waiting.await.err(), Some(denied));
        let view = h.snapshot(id).await.unwrap().task;
        assert!(view.paused);
        assert_eq!(view.deleting, deleting);
        assert_eq!(h.download_ready(id).await.err(), Some(denied));
        drop(down);
        assert_eq!(receipt.phase(), Phase::Draining);
        drop(up);
        assert_eq!(receipt.wait().await, Ok(Outcome::Applied));
        assert_eq!(
            h.active().await.unwrap(),
            Slots {
                downloads: 0,
                uploads: 0
            }
        );
        if deleting {
            assert_eq!(h.snapshot(id).await, Err(Error::Missing));
        } else {
            h.submit(Resume(Task(id)))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            // 继续不领取正文名额，仍保留以前通过验证的范围和分享许可。
            assert_eq!(
                h.active().await.unwrap(),
                Slots {
                    downloads: 0,
                    uploads: 0
                }
            );
            drop(h.upload_ready(id, 2..5).await.unwrap());
            h.submit(Remove(id)).await.unwrap().wait().await.unwrap();
        }
    }
    finish(h, w).await;
}

#[tokio::test]
async fn protocol_pause_drains_old_generation_without_waking_a_waiter_after_resume() {
    let (h, w) = start(0, 0);
    let id = task(&h, Bt, "paused").await;
    let other = task(&h, Ed2k, "other").await;
    let mut a = Box::pin(h.download_ready(id));
    let mut b = Box::pin(h.download_ready(other));
    pending(a.as_mut()).await;
    pending(b.as_mut()).await;
    h.submit(Pause(Protocol(Bt)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(a.await.err(), Some(Error::Paused));
    h.submit(Resume(Protocol(Bt)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    h.submit(SetSlots(Slots {
        downloads: 1,
        uploads: 0,
    }))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let remaining = timeout(Duration::from_secs(2), b).await.unwrap().unwrap();
    let mut fresh = Box::pin(h.download_ready(id));
    pending(fresh.as_mut()).await;
    drop(remaining);
    drop(
        timeout(Duration::from_secs(2), fresh)
            .await
            .unwrap()
            .unwrap(),
    );
    finish(h, w).await;
}

#[tokio::test]
async fn lease_from_another_controller_cannot_commit_progress_to_a_same_named_task() {
    let (a, wa) = start(1, 1);
    let (b, wb) = start(1, 1);
    let ia = task(&a, Bt, "same").await;
    let ib = task(&b, Bt, "same").await;
    let old = a.download_ready(ia).await.unwrap();
    assert_eq!(b.verified(&old, 0..10).await, Err(Error::Stale));
    assert_eq!(b.complete(&old).await, Err(Error::Stale));
    assert_eq!(b.snapshot(ib).await.unwrap().task.verified, 0);
    a.verified(&old, 0..10).await.unwrap();
    a.complete(&old).await.unwrap();
    drop(old);
    finish(a, wa).await;
    finish(b, wb).await;
}

#[tokio::test]
async fn pending_body_wait_is_cancelled_before_last_handle_leaves_deleting_task() {
    let (h, w) = start(1, 1);
    let id = task(&h, Ed2k, "data").await;
    let lease = h.download_ready(id).await.unwrap();
    let mut req = lease.try_reserve(DiskId(1), 0..5, deadline()).unwrap();
    let bw = h.bandwidth();
    bw.set_limit(Scope::Combined, Limit::Blocked);
    let scope = Scope::Task(id, Direction::Download);
    let mut io = Box::pin(req.transfer(5, |_| panic!("撤销后不应读正文")));
    pending(io.as_mut()).await;
    assert_eq!(bw.waiting(scope), 1);
    let op = h.submit(Remove(id)).await.unwrap();
    lease.cancelled().await;
    assert_eq!(
        io.await.unwrap_err().kind(),
        std::io::ErrorKind::Interrupted
    );
    assert_eq!(bw.waiting(scope), 0);
    assert_eq!(op.phase(), Phase::Draining);
    drop((req, lease));
    assert_eq!(op.wait().await, Ok(Outcome::Applied));
    assert_eq!(h.snapshot(id).await.err(), Some(Error::Missing));
    assert_eq!(h.window_usage(), Default::default());
    assert_eq!(bw.usage(Scope::Combined), Default::default());
    finish(h, w).await;
}

#[tokio::test]
async fn close_rejects_new_work_while_all_queued_directions_are_drained() {
    let (h, w) = start(1, 0);
    let id = task(&h, Bt, "sharing").await;
    let other = task(&h, Http, "web").await;
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..5).await.unwrap();
    let mut a = Box::pin(h.upload_ready(id, 0..5));
    let mut b = Box::pin(h.download_ready(other));
    pending(a.as_mut()).await;
    pending(b.as_mut()).await;
    h.close().await.unwrap();
    d.cancelled().await;
    assert_eq!(a.await.err(), Some(Error::Closed));
    assert_eq!(b.await.err(), Some(Error::Closed));
    assert_eq!(h.submit(Resume(All)).await.err(), Some(Error::Closed));
    assert!(!w.is_finished());
    drop(d);
    timeout(Duration::from_secs(2), w).await.unwrap().unwrap();
}
