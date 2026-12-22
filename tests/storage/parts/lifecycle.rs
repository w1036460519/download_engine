//! 将跨文件片的排队、校验落盘和断点提交分开，使用真实文件与 SQLite 验证各阶段取消。
use super::*;
use download_kernel::controller::{Phase, Target};
use std::{
    pin::Pin,
    task::{Context, Waker},
};
use tokio::{runtime::Builder, sync::oneshot};

// 独立的单线程阻塞池只承载本测试发起的磁盘作业。控制器仍可提交管理命令。
fn on_disk<T>(job: impl Future<Output = T>) -> T {
    let runtime = Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), job)
            .await
            .unwrap()
    })
}

// 先占住唯一阻塞线程，再轮询一次 verify_unit。磁盘作业已经入队，未开始扫描文件。
// 发送或释放返回的句柄即可放行，测试断言失败时不会在运行时析构中永久等待。
async fn queued(job: Pin<&mut impl Future>) -> oneshot::Sender<()> {
    let (go, hold) = oneshot::channel();
    let (ready, entered) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        ready.send(()).unwrap();
        let _ = hold.blocking_recv();
    });
    entered.await.unwrap();
    assert!(
        job.poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    go
}

// 校验通过的整片已同步到选中文件。保持 verify_unit 未轮询，控制器尚未收到提交消息。
async fn projected(h: &EngineHandle, id: TaskId, bytes: u64, job: Pin<&mut impl Future>) {
    queued(job).await.send(()).unwrap();
    tokio::task::spawn_blocking(|| ()).await.unwrap();
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!(view.written, bytes);
    assert_eq!(
        (view.verified, view.shareable, view.recoverable),
        (bytes - 4, bytes - 4, bytes - 4)
    );
}

#[test]
fn immediate_resume_requires_a_fresh_receipt_for_each_projected_piece() {
    let f = Store::new();
    on_disk(async {
        let (h, w) = f.open().await;
        let rounds = 8;
        let files = (0..=rounds)
            .map(|n| {
                let len = if n == 0 || n == rounds { 2 } else { 4 };
                f.selected(&format!("part{n}"), len, true)
            })
            .collect();
        let id = create(
            &h,
            add(
                Bt,
                "pause",
                Layout::Torrent {
                    piece_length: 4,
                    entries: files,
                },
            ),
        )
        .await;
        let target = Target::Task(id);
        let mut d = h.download_ready(id).await.unwrap();
        let mut expected = Vec::new();
        for i in 0..rounds {
            let data = [i as u8; 4];
            let start = u64::from(i) * 4;
            let unit = v1(start, &data);
            write(&h, &d, start, &data).await.unwrap();
            let mut pending = Box::pin(h.verify_unit(&d, unit.clone()));
            projected(&h, id, start + 4, pending.as_mut()).await;
            let pause = h.submit(Command::Pause(target)).await.unwrap();
            let resume = h.submit(Command::Resume(target)).await.unwrap();
            d.cancelled().await;
            assert_eq!(pending.await, Err(Error::Stale));
            drop(d);
            pause.wait().await.unwrap();
            resume.wait().await.unwrap();
            assert_eq!(h.units(id).await.unwrap().len(), i as usize);
            assert_eq!(
                h.upload_ready(id, unit.range.clone()).await.err(),
                Some(Error::NotVerified)
            );
            d = h.download_ready(id).await.unwrap();
            h.verify_unit(&d, unit).await.unwrap();
            expected.extend(record(i, &data));
        }
        h.complete(&d).await.unwrap();
        drop(d);
        assert_eq!(fs::read(path(&f)).unwrap(), expected);
        close(h, w).await;
        let (h, w) = f.open().await;
        let view = h.snapshot(id).await.unwrap().task;
        assert_eq!(view.recoverable, u64::from(rounds) * 4);
        assert_eq!(view.download, Download::Completed);
        close(h, w).await;
    });
}

#[test]
fn purge_waits_for_abandoned_queued_verification_before_reusing_paths() {
    let f = Store::new();
    let controller = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (h, w) = controller.block_on(f.open());
    on_disk(async {
        let command = || add(Bt, "purge", layout(&f, true));
        let id = create(&h, command()).await;
        let old_parts = path(&f);
        let d = h.download_ready(id).await.unwrap();
        write(&h, &d, 0, b"XYab").await.unwrap();
        let mut pending = Box::pin(h.verify_unit(&d, v1(0, b"XYab")));
        let go = queued(pending.as_mut()).await;
        drop(pending);
        let purge = h.submit(Command::Purge(id)).await.unwrap();
        d.cancelled().await;
        drop(d);
        // 仅后台校验仍持有旧凭证，不能提前删除文件或把旧任务当作重加成功。
        assert_eq!(apply(&h, command()).await, Err(Error::Deleting));
        assert_eq!(purge.phase(), Phase::Draining);
        assert!(old_parts.exists());
        assert_eq!(fs::metadata(f.path("a")).unwrap().len(), 0);
        go.send(()).unwrap();
        purge.wait().await.unwrap();
        assert!(!old_parts.exists());
        let next = create(&h, command()).await;
        assert_ne!(next, id);
        assert_eq!(h.snapshot(id).await.err(), Some(Error::Missing));
        assert!(h.units(next).await.unwrap().is_empty());
        let d = h.download_ready(next).await.unwrap();
        write(&h, &d, 0, b"new!").await.unwrap();
        h.verify_unit(&d, v1(0, b"new!")).await.unwrap();
        drop(d);
        assert_eq!(fs::read(path(&f)).unwrap(), record(0, b"new!"));
        assert_eq!(fs::read(f.path("a")).unwrap(), b"ne");
        assert_eq!(fs::read(f.path("b")).unwrap(), b"w!");
        close(h, w).await;
    });
}

#[test]
fn abrupt_exit_after_projection_never_publishes_uncommitted_piece() {
    const CHILD: &str = "DOWNLOAD_KERNEL_PARTS_EXIT_DB";
    if let Some(path) = std::env::var_os(CHILD) {
        on_disk(async {
            let (h, _w) = Store::open_at(path.into()).await.unwrap();
            let id = h.task_ids().await.unwrap()[0];
            let d = h.download_ready(id).await.unwrap();
            write(&h, &d, 0, b"XYab").await.unwrap();
            let mut pending = Box::pin(h.verify_unit(&d, v1(0, b"XYab")));
            projected(&h, id, 8, pending.as_mut()).await;
            std::process::exit(23);
        });
    }
    let f = Store::new();
    let id = on_disk(async {
        let (h, w) = f.open().await;
        let id = create(&h, add(Bt, "crash", layout(&f, true))).await;
        let d = h.download_ready(id).await.unwrap();
        write(&h, &d, 8, b"ghUV").await.unwrap();
        h.verify_unit(&d, v1(8, b"ghUV")).await.unwrap();
        drop(d);
        close(h, w).await;
        id
    });
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "parts::lifecycle::abrupt_exit_after_projection_never_publishes_uncommitted_piece",
            "--nocapture",
        ])
        .env(CHILD, f.path("tasks.db"))
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(23),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    on_disk(async {
        let (h, w) = f.open().await;
        assert_eq!(h.units(id).await.unwrap(), vec![v1(8, b"ghUV")]);
        let view = h.snapshot(id).await.unwrap().task;
        assert_eq!((view.verified, view.shareable, view.written), (4, 4, 4));
        assert_eq!(
            h.upload_ready(id, 0..4).await.err(),
            Some(Error::NotVerified)
        );
        let d = h.download_ready(id).await.unwrap();
        write(&h, &d, 0, b"XYab").await.unwrap();
        h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
        assert_eq!(fs::read(path(&f)).unwrap(), received());
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        drop(d);
        close(h, w).await;
    });
}
