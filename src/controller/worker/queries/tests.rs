//! 让真实数据库工作在指定位置等待。只有无关查询返回才能释放它，避免依赖轮询时机。
use super::*;
use crate::{
    EngineHandle, Protocol, TaskKey,
    controller::{Command, Config, Outcome, Slots},
    storage::Store,
    transfer::WindowConfig,
};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(3);

async fn fixture() -> (
    EngineHandle,
    Worker,
    tokio::sync::mpsc::Receiver<crate::controller::Message>,
    tempfile::TempDir,
) {
    let config = Config {
        slots: Slots {
            downloads: 1,
            uploads: 1,
        },
        windows: WindowConfig {
            requests: 2,
            task_requests: 1,
            bytes: 256,
            disk_jobs: 1,
            disk_high: 128,
            disk_low: 32,
        },
        queue_capacity: 1.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    let (handle, mut worker, receiver) = EngineHandle::build(config).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (store, recovery, _) =
        Store::open(crate::storage::StorePath::Explicit(dir.path().join("db")))
            .await
            .unwrap();
    worker.recover(store, recovery).await.unwrap();
    (handle, worker, receiver, dir)
}

async fn add(worker: &mut Worker, protocol: Protocol) -> TaskId {
    let (tx, rx) = oneshot::channel();
    let command = Command::Add {
        key: TaskKey {
            protocol,
            fingerprint: "q".into(),
            destination: "file".into(),
        },
        size: 3,
        paused: false,
    };
    worker
        .handle(crate::controller::Message::Submit(command, None, None, tx))
        .await
        .unwrap();
    worker.advance_commands().await.unwrap();
    let Outcome::Added(id) = rx.await.unwrap().unwrap().wait().await.unwrap() else {
        panic!("未取得任务编号")
    };
    id
}

#[tokio::test]
async fn progress_events_are_independent_of_scheduler_updates_and_duplicate_verification() {
    let (h, mut worker, receiver, _dir) = fixture().await;
    let id = add(&mut worker, Protocol::Bt).await;
    let running = tokio::spawn(worker.run(receiver));
    let download = h.download_ready(id).await.unwrap();
    let mut events = h.events.subscribe();
    let mut scheduler = h.updates.clone();
    scheduler.borrow_and_update();
    h.verified(&download, 0..3).await.unwrap();
    assert!(events.has_changed().unwrap());
    events.borrow_and_update();
    h.verified(&download, 0..3).await.unwrap();
    assert!(!events.has_changed().unwrap());
    let upload = h.upload_ready(id, 0..3).await.unwrap();
    let mut window = upload
        .try_reserve(
            crate::transfer::DiskId(1),
            0..3,
            tokio::time::Instant::now() + WAIT,
        )
        .unwrap();
    events.borrow_and_update();
    assert_eq!(window.transfer(3, |_| Ok(2)).await.unwrap(), 2);
    assert!(events.has_changed().unwrap());
    assert_eq!(h.snapshot(id).await.unwrap().task.uploaded, 2);
    assert!(!scheduler.has_changed().unwrap());
    drop((window, upload, download));
    h.shutdown().await.unwrap();
    running.await.unwrap();
}

#[tokio::test]
async fn one_slot_read_queue_never_exposes_inflight_membership_or_blocks_a_different_task() {
    let (h, mut w, receiver, _dir) = fixture().await;
    let a = add(&mut w, Protocol::Bt).await;
    let b = add(&mut w, Protocol::Ed2k).await;
    let manager = h.management();
    let (entered, start) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let read = manager.snapshot(a);
    let ids = manager.task_ids();
    let list = manager.list();
    let connections = manager.connections(a);
    let limit = manager.limit(Scope::Task(a, Direction::Download));
    let traffic = manager.traffic(a, Direction::Download, None);
    tokio::pin!(read, ids, list, connections, limit, traffic);
    let (result, ()) = tokio::join!(
        w.database(Change::Membership(a), move |_| {
            entered.send(()).unwrap();
            wait.recv_timeout(WAIT * 2).unwrap();
            Ok(())
        }),
        async {
            start.await.unwrap();
            // 单槽通道先后收到冲突查询，然后收到其他任务查询。冲突者提前返回也算失败。
            tokio::select! {
                biased;
                _ = &mut read => panic!("提前暴露了尚未提交的任务"),
                _ = &mut ids => panic!("提前暴露了尚未提交的列表"),
                _ = &mut list => panic!("提前暴露了尚未提交的任务快照"),
                _ = &mut connections => panic!("提前暴露了尚未提交的连接"),
                _ = &mut limit => panic!("提前暴露了尚未提交的任务限速"),
                _ = &mut traffic => panic!("提前暴露了尚未提交的限速详情"),
                response = timeout(WAIT,manager.snapshot(b)) => assert_eq!(response.unwrap().unwrap().task.protocol,Protocol::Ed2k),
            }
            assert_eq!(
                timeout(WAIT, manager.active())
                    .await
                    .unwrap()
                    .unwrap()
                    .uploads,
                0
            );
            release.send(()).unwrap();
        }
    );
    result.unwrap();
    let job = tokio::spawn(w.run(receiver));
    assert_eq!(
        timeout(WAIT, read).await.unwrap().unwrap().task.protocol,
        Protocol::Bt
    );
    assert_eq!(timeout(WAIT, ids).await.unwrap().unwrap(), [a, b]);
    assert_eq!(timeout(WAIT, list).await.unwrap().unwrap().len(), 2);
    assert!(
        timeout(WAIT, connections)
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    assert!(timeout(WAIT, limit).await.unwrap().unwrap().saved.is_none());
    assert!(!timeout(WAIT, traffic).await.unwrap().unwrap().blocked());
    h.shutdown().await.unwrap();
    job.await.unwrap();
    assert_eq!(manager.snapshot(b).await, Err(Error::Closed));
}

#[tokio::test]
async fn controller_abort_wakes_observers_of_unconfirmed_protocol_change() {
    let (h, mut w, _receiver, _dir) = fixture().await;
    let a = add(&mut w, Protocol::Bt).await;
    let b = add(&mut w, Protocol::Ed2k).await;
    let (entered, start) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let job = tokio::spawn(async move {
        w.database(Change::State(Target::Protocol(Protocol::Bt)), move |_| {
            entered.send(()).unwrap();
            wait.recv_timeout(WAIT * 2).unwrap();
            Ok(())
        })
        .await
    });
    start.await.unwrap();
    let read = h.snapshot(a);
    tokio::pin!(read);
    tokio::select! {
        biased;
        _ = &mut read => panic!("不能发布未提交的暂停状态"),
        response = timeout(WAIT,h.snapshot(b)) => assert!(response.unwrap().is_ok()),
    }
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    assert_eq!(timeout(WAIT, read).await.unwrap(), Err(Error::Closed));
}

#[tokio::test]
async fn final_upload_release_wakes_the_driver_that_observed_stopping() {
    let (h, mut worker, receiver, _dir) = fixture().await;
    let id = add(&mut worker, Protocol::Ed2k).await;
    let running = tokio::spawn(worker.run(receiver));
    let download = h.download_ready(id).await.unwrap();
    h.verified(&download, 0..3).await.unwrap();
    h.complete(&download).await.unwrap();
    drop(download);
    let manager = h.management();
    manager
        .submit(Command::Policy(
            id,
            crate::SharePolicy::Ratio(1.try_into().unwrap()),
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let upload = h.upload_ready(id, 0..3).await.unwrap();
    let mut window = upload
        .try_reserve(
            crate::transfer::DiskId(1),
            0..3,
            tokio::time::Instant::now() + WAIT,
        )
        .unwrap();
    assert_eq!(window.transfer(3, |_| Ok(3)).await.unwrap(), 3);
    // 先消费已经达到倍率的通知。此时还有上传引用，驱动只能看到 Stopping。
    let mut changes = h.updates.clone();
    assert_eq!(
        h.snapshot(id).await.unwrap().task.share,
        crate::Share::Stopping
    );
    changes.borrow_and_update();
    drop((window, upload));
    timeout(WAIT, changes.changed())
        .await
        .expect("上传排空后必须再次通知驱动")
        .unwrap();
    assert_eq!(
        h.snapshot(id).await.unwrap().task.share,
        crate::Share::TargetReached
    );
    h.shutdown().await.unwrap();
    running.await.unwrap();
}
