//! 在真实收发已进入共享队列后撤销，再从已提交的 HTTP 和 BT 断点重连。
use super::*;

async fn pause_and_delete() {
    let f = Fixture::open(5).await;
    let c = f.start().await;
    let bt_target = Target::Protocol(Bt);
    f.apply(Command::Pause(bt_target)).await;
    c.bt_down.revoked(BtError::Cancelled).await;
    c.bt_up.revoked(BtError::Cancelled).await;
    // 协议开关不修改单任务的手动暂停意图。
    let view = f.h.snapshot(f.bt.id()).await.unwrap();
    assert!(view.protocol_paused && !view.global_paused && !view.task.paused);
    assert_eq!(
        f.h.upload_ready(f.bt.id(), 0..1).await.err(),
        Some(Error::Paused)
    );
    assert_eq!(f.h.window_usage().bytes, 3 * BLOCK);
    assert_eq!(f.bw.waiting(Scope::Protocol(Bt, Upload)), 0);
    assert_eq!(f.bw.waiting(Scope::Protocol(Bt, Down)), 0);
    assert_eq!(f.h.network().usage().connected, 3);

    let old = f.ed.id();
    f.apply(Command::Purge(old)).await;
    c.ed_down.revoked(Ed2kError::Cancelled).await;
    c.ed_up.revoked(Ed2kError::Cancelled).await;
    assert!(f.ed.peers().is_empty());
    assert!(f.h.network().sources(old).is_empty());
    assert_eq!(f.h.snapshot(old).await.err(), Some(Error::Missing));
    assert_eq!(
        f.h.upload_ready(old, 0..1).await.err(),
        Some(Error::Missing)
    );
    assert!(!f.dir.path().join("ed").exists());
    assert_eq!(f.bw.usage(Scope::Task(old, Down)).transferred, 0);
    assert_eq!(f.h.window_usage().bytes, BLOCK);
    assert_eq!(f.h.network().usage().connected, 1);

    let http_target = Target::Task(f.http);
    f.apply(Command::Pause(http_target)).await;
    c.http.revoked(HttpError::Cancelled).await;
    f.drained().await;
    let before = f.bw.usage(Scope::Combined).transferred;
    f.bw.set_limit(Scope::Combined, Limit::Unlimited);
    f.apply(Command::Resume(bt_target)).await;
    assert!(f.h.snapshot(f.http).await.unwrap().task.paused);
    // 协议恢复只解除暂停。这里直接拨号，需像 BT 调度器一样先检查断点文件。
    f.h.management().prepare_task(f.bt.id()).await.unwrap();
    let mut bt = f.bt_source(true).await;
    f.apply(Command::Resume(http_target)).await;
    let mut http = f.http_source(true).await;
    http.socket.write_all(&LAST_HTTP).await.unwrap();
    bt::send(&mut bt.socket, &bt::piece(1, 0, &LAST_BT)).await;
    http.job.await.unwrap().unwrap();
    assert_eq!(bt::read(&mut bt.socket).await, [4, 0, 0, 0, 1]);
    assert_eq!(bt::read(&mut bt.socket).await, [3]);
    drop(bt.socket);
    bt.job.await.unwrap().unwrap();
    assert_eq!(
        f.bw.usage(Scope::Combined).transferred - before,
        (2 * BLOCK) as u128
    );
    f.check_http_bt().await;

    // 同路径重建后旧任务的来源、分享许可、断点均不能指向新的实例。
    let replacement = Link::parse(&ed::url((ed::PART + BLOCK) as u64, f.root))
        .unwrap()
        .add(&f.h, f.dir.path().join("ed"), false)
        .await
        .unwrap();
    assert_ne!(replacement.id(), old);
    assert_eq!(
        f.h.upload_ready(old, 0..1).await.err(),
        Some(Error::Missing)
    );
    assert_eq!(
        f.h.upload_ready(replacement.id(), 0..1).await.err(),
        Some(Error::NotVerified)
    );
    assert!(f.h.units(replacement.id()).await.unwrap().is_empty());
    assert!(fs::read(f.dir.path().join("ed")).unwrap().is_empty());
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_pause_resume_and_purge_do_not_cross_protocols_or_task_instances() {
    timeout(ed::TIME, pause_and_delete()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn global_pause_drains_four_buffers_and_the_fifth_waiter() {
    timeout(ed::TIME, async {
        // 请求和磁盘作业都有五个名额，全局字节数只够容纳四块。
        let f = Fixture::open(4).await;
        let c = f.start().await;
        assert_eq!(f.h.window_usage().waiting, 1);
        assert_eq!(f.bw.waiting(Scope::Combined), 4);
        f.apply(Command::Pause(Target::All)).await;
        for id in [f.http, f.bt.id(), f.ed.id()] {
            let view = f.h.snapshot(id).await.unwrap();
            assert!(view.global_paused && !view.protocol_paused && !view.task.paused);
        }
        c.bt_down.revoked(BtError::Cancelled).await;
        c.bt_up.revoked(BtError::Cancelled).await;
        c.ed_down.revoked(Ed2kError::Cancelled).await;
        c.ed_up.revoked(Ed2kError::Cancelled).await;
        c.http.revoked(HttpError::Cancelled).await;
        f.drained().await;
        let frozen = f.bw.usage(Scope::Combined).transferred;
        f.bw.set_limit(Scope::Combined, Limit::Unlimited);
        f.apply(Command::Resume(Target::All)).await;
        for (id, prefix) in [(f.http, BLOCK), (f.bt.id(), BLOCK), (f.ed.id(), ed::PART)] {
            let view = f.h.snapshot(id).await.unwrap();
            assert!(!view.global_paused && !view.protocol_paused && !view.task.paused);
            assert_eq!(view.task.recoverable, prefix as u64);
        }
        assert_eq!(f.bw.usage(Scope::Combined).transferred, frozen);
        f.close().await;
    })
    .await
    .unwrap();
}
