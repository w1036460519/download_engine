//! 使用真实的临时 SQLite 库和普通文件，模拟正常退出、突然丢失执行者以及文件替换。
#[path = "persistence/management.rs"]
mod management;
#[path = "persistence/migration.rs"]
mod migration;
#[path = "common/pending.rs"]
mod pending;
use download_kernel::{
    Download, EngineHandle, Error, Protocol, Share, SharePolicy, TaskId, TaskKey,
    controller::{Command, Config, OperationId, Outcome, Slots, Target},
    storage::{Entry, Evidence, Layout, Unit},
    transfer::{DiskId, WindowConfig},
};
use rusqlite::Connection;
use sha1::{Digest, Sha1};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{task::JoinHandle, time::Instant};

fn config() -> Config {
    Config {
        slots: Slots {
            downloads: 3,
            uploads: 2,
        },
        windows: WindowConfig {
            requests: 8,
            task_requests: 4,
            bytes: 256,
            disk_jobs: 2,
            disk_high: 128,
            disk_low: 32,
        },
        queue_capacity: 32.try_into().unwrap(),
        completed_history: 32.try_into().unwrap(),
    }
}

struct Fixture {
    _dir: TempDir,
    db: PathBuf,
    file: PathBuf,
    dest: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        let file = path.join("片段.part");
        fs::write(&file, b"abcdefgh").unwrap();
        Self {
            db: path.join("kernel.sqlite"),
            file,
            dest: path.join("完整.bin"),
            _dir: dir,
        }
    }
    async fn open(&self) -> (EngineHandle, JoinHandle<()>) {
        EngineHandle::open(config(), self.db.clone()).await.unwrap()
    }
    fn add(&self, p: Protocol) -> Command {
        Command::Add {
            key: TaskKey {
                protocol: p,
                fingerprint: "fixture".into(),
                destination: self.dest.to_str().unwrap().into(),
            },
            size: 8,
            paused: false,
        }
    }
    async fn create(&self, h: &EngineHandle, p: Protocol) -> TaskId {
        let receipt = h.submit(self.add(p)).await.unwrap();
        let Outcome::Added(id) = receipt.wait().await.unwrap() else {
            panic!()
        };
        id
    }
    /// 走真实文件、校验和恢复流程，普通 Add 只保留任务配置。
    async fn seed(&self, h: &EngineHandle) -> TaskId {
        let command = Command::AddLayout {
            key: TaskKey {
                protocol: Protocol::Bt,
                fingerprint: "seed".into(),
                destination: self.dest.to_str().unwrap().into(),
            },
            layout: Layout::Files(vec![Entry::Selected {
                path: self.dest.clone(),
                length: 8,
                share: true,
            }]),
            paused: false,
        };
        let Outcome::Added(id) = h.submit(command).await.unwrap().wait().await.unwrap() else {
            panic!("未返回任务编号");
        };
        let down = h.download_ready(id).await.unwrap();
        let data = b"abcdefgh";
        let mut window = down
            .try_reserve(DiskId(1), 0..8, Instant::now() + Duration::from_secs(10))
            .unwrap();
        window.transfer(data.len(), Ok).await.unwrap();
        h.write(window, data.to_vec()).await.unwrap();
        h.verify_unit(
            &down,
            Unit {
                range: 0..8,
                evidence: Evidence::BtSha1 {
                    piece: Sha1::digest(data).into(),
                },
            },
        )
        .await
        .unwrap();
        h.complete(&down).await.unwrap();
        id
    }
}

async fn apply(h: &EngineHandle, command: Command) -> OperationId {
    let r = h.submit(command).await.unwrap();
    assert_eq!(r.wait().await, Ok(Outcome::Applied));
    r.id()
}

async fn shutdown(h: EngineHandle, w: JoinHandle<()>) {
    h.shutdown().await.unwrap();
    w.await.unwrap();
}

async fn crash(w: JoinHandle<()>) {
    w.abort();
    assert!(w.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn restart_retains_task_identity_and_intent_but_not_old_receipts() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let bt = f.create(&h, Protocol::Bt).await;
    let ed = f.create(&h, Protocol::Ed2k).await;
    let policy = SharePolicy::Ratio(3.try_into().unwrap());
    apply(&h, Command::Policy(bt, policy)).await;
    apply(&h, Command::Sharing(bt, false)).await;
    apply(&h, Command::Priority(bt, 7)).await;
    apply(&h, Command::Pause(Target::Task(bt))).await;
    apply(&h, Command::Pause(Target::Protocol(Protocol::Ed2k))).await;
    let pause = apply(&h, Command::Pause(Target::All)).await;
    let failed = h
        .submit(Command::Sharing(f.create(&h, Protocol::Http).await, true))
        .await
        .unwrap();
    assert_eq!(failed.wait().await, Err(Error::Unsupported));
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.task_ids().await.unwrap().len(), 3);
    assert_eq!(
        h.operation(failed.id()).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(
        h.retry(pause, Command::Resume(Target::All)).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(
        h.retry(pause, Command::Pause(Target::All)).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(bt, f.create(&h, Protocol::Bt).await);
    let view = h.snapshot(bt).await.unwrap();
    assert!(view.task.paused && view.global_paused);
    assert_eq!(view.priority, 7);
    assert_eq!(view.task.policy, policy);
    apply(&h, Command::Resume(Target::All)).await;
    assert_eq!(h.download_ready(ed).await.err(), Some(Error::Paused));
    apply(&h, Command::Resume(Target::Task(bt))).await;
    assert_eq!(h.snapshot(bt).await.unwrap().task.share, Share::Stopped);
    assert_eq!(
        h.upload_ready(bt, 0..1).await.err(),
        Some(Error::SharingStopped)
    );
    shutdown(h, w).await;
}

#[tokio::test]
async fn restart_never_turns_memory_only_verification_into_upload_permission() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let lease = h.download_ready(id).await.unwrap();
    h.verified(&lease, 0..8).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 8);
    drop(lease);
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.verified, state.recoverable, state.shareable),
        (0, 0, 0)
    );
    shutdown(h, w).await;
}

#[tokio::test]
async fn interrupted_removal_is_not_replayed_on_reopen() {
    for purge in [false, true] {
        let f = Fixture::new();
        let (h, w) = f.open().await;
        let id = f.seed(&h).await;
        let lease = h.upload_ready(id, 0..4).await.unwrap();
        let cmd = if purge {
            Command::Purge(id)
        } else {
            Command::Remove(id)
        };
        let receipt = h.submit(cmd.clone()).await.unwrap();
        lease.cancelled().await;
        // 阻止删除越过等待凭证释放的阶段，模拟操作已受理但尚未提交时退出。
        assert!(h.snapshot(id).await.unwrap().task.deleting);
        crash(w).await;
        drop((h, lease));
        let (h, w) = f.open().await;
        let state = h.snapshot(id).await.unwrap().task;
        assert!(!state.deleting);
        assert_eq!(state.recoverable, 8);
        assert_eq!(
            h.retry(receipt.id(), cmd.clone()).await.err(),
            Some(Error::UnknownOperation)
        );
        assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
        apply(&h, cmd).await;
        shutdown(h, w).await;
        assert_eq!(f.dest.exists(), !purge);
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
        let db = Connection::open(&f.db).unwrap();
        for table in ["tasks", "task_files", "task_resume"] {
            let count: i64 = db
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 0);
        }
    }
}

#[tokio::test]
async fn completed_share_ratio_and_uploaded_bytes_are_not_reset() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.seed(&h).await;
    apply(
        &h,
        Command::Policy(id, SharePolicy::Ratio(1.try_into().unwrap())),
    )
    .await;
    let up = h.upload_ready(id, 0..8).await.unwrap();
    let req = up
        .try_reserve(DiskId(1), 0..8, Instant::now() + Duration::from_secs(10))
        .unwrap();
    let mut buffer = h.read_upload(req).await.unwrap();
    buffer.send(|bytes| Ok(bytes.len())).await.unwrap();
    drop((up, buffer));
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!((view.uploaded, view.share), (8, Share::TargetReached));
    assert_eq!(
        h.upload_ready(id, 0..8).await.err(),
        Some(Error::SharingStopped)
    );
    shutdown(h, w).await;
}

#[tokio::test]
async fn database_ownership_and_format_are_checked_before_use() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    assert_eq!(
        EngineHandle::open(config(), &f.db).await.err(),
        Some(Error::Busy)
    );
    assert_eq!(
        EngineHandle::open(config(), Path::new("relative.db"))
            .await
            .err(),
        Some(Error::InvalidInput)
    );
    let unrelated = f.db.with_extension("old");
    let db = Connection::open(&unrelated).unwrap();
    db.execute_batch("CREATE TABLE old_tasks(id INTEGER); INSERT INTO old_tasks VALUES(9);")
        .unwrap();
    assert_eq!(
        EngineHandle::open(config(), &unrelated).await.err(),
        Some(Error::InvalidStore)
    );
    assert_eq!(
        db.query_row("SELECT id FROM old_tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        9
    );
    shutdown(h, w).await;
}

#[tokio::test]
async fn completed_task_recovers_only_while_the_output_is_present() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.seed(&h).await;
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.download, state.recoverable),
        (Download::Completed, 8)
    );
    h.management().prepare_task(id).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 8);
    shutdown(h, w).await;
    fs::remove_file(&f.dest).unwrap();
    let (h, w) = f.open().await;
    // 列表查询不读盘。只有实际调度才发现输出丢失并撤销原有进度。
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    h.management().prepare_task(id).await.unwrap();
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!((state.recoverable, state.shareable), (0, 0));
    assert_ne!(state.download, Download::Completed);
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
    shutdown(h, w).await;
}

#[tokio::test]
async fn operations_are_scoped_to_the_database_and_eviction_never_replays_a_command() {
    let a = Fixture::new();
    let b = Fixture::new();
    let (h, w) = a.open().await;
    let id = a.create(&h, Protocol::Bt).await;
    let old = apply(&h, Command::Pause(Target::Task(id))).await;
    let new = apply(&h, Command::Resume(Target::Task(id))).await;
    assert_eq!(
        h.operation(new).await.unwrap().wait().await,
        Ok(Outcome::Applied)
    );
    shutdown(h, w).await;
    let (h, w) = b.open().await;
    let other = b.create(&h, Protocol::Bt).await;
    assert_ne!(id, other);
    assert_eq!(h.operation(old).await.err(), Some(Error::UnknownOperation));
    assert_eq!(h.snapshot(id).await, Err(Error::Missing));
    shutdown(h, w).await;
    let mut cfg = config();
    cfg.completed_history = 1.try_into().unwrap();
    let (h, w) = EngineHandle::open(cfg, &a.db).await.unwrap();
    assert_eq!(
        h.retry(old, Command::Pause(Target::Task(id))).await.err(),
        Some(Error::UnknownOperation)
    );
    assert_eq!(h.operation(new).await.err(), Some(Error::UnknownOperation));
    let fresh = apply(&h, Command::Resume(Target::Task(id))).await;
    assert_ne!(fresh, new);
    assert!(!h.snapshot(id).await.unwrap().task.paused);
    shutdown(h, w).await;
}

#[test]
fn delayed_storage_pause_waits_for_storage_and_survives_restart() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let f = Fixture::new();
            let (h, w) = f.open().await;
            let a = f.create(&h, Protocol::Bt).await;
            let b = f.create(&h, Protocol::Ed2k).await;
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            ready.await.unwrap();
            let baseline = Instant::now();
            assert!(!h.snapshot(b).await.unwrap().task.paused);
            let baseline = baseline.elapsed();

            // 先让控制器收到暂停。只有另一个任务的快照、任务列表和名额都返回后，才释放阻塞线程。
            let management = h.management();
            let start = Instant::now();
            let pause = management.submit(Command::Pause(Target::Task(a)));
            tokio::pin!(pause);
            pending::pending(pause.as_mut()).await;
            tokio::task::yield_now().await;
            let queried=tokio::time::timeout(Duration::from_secs(2),async {
                assert!(!management.snapshot(b).await.unwrap().task.paused);
                let at=start.elapsed();
                assert_eq!(management.task_ids().await.unwrap(),[a,b]);
                assert_eq!(management.active().await.unwrap().downloads,0);
                at
            }).await.expect("暂停等待数据库时仍应能查询其他任务");
            tokio::time::sleep(Duration::from_millis(100)).await;
            pending::pending(pause.as_mut()).await;
            let released=start.elapsed();
            release.send(()).unwrap();
            let receipt=pause.await.unwrap();
            let accepted=start.elapsed();
            let op=receipt.id();
            assert_eq!(receipt.wait().await, Ok(Outcome::Applied));
            worker.await.unwrap();
            assert!(accepted >= released);
            eprintln!("阻塞线程占用 {released:?}，暂停受理 {accepted:?}，其他任务快照从 {baseline:?} 到 {queried:?}");
            shutdown(h, w).await;
            let (h, w) = f.open().await;
            assert!(h.snapshot(a).await.unwrap().task.paused);
            assert!(!h.snapshot(b).await.unwrap().task.paused);
            assert_eq!(
                h.operation(op).await.err(),
                Some(Error::UnknownOperation)
            );
            shutdown(h, w).await;
        });
}

#[tokio::test]
async fn management_handles_share_intent_and_never_import_a_default_ratio() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let first = h.management();
    let second = h.management();
    let mut tasks = Vec::new();
    for protocol in [Protocol::Bt, Protocol::Ed2k] {
        let cmd = f.add(protocol);
        let receipt = first.submit(cmd.clone()).await.unwrap();
        let repeated = second.retry(receipt.id(), cmd).await.unwrap();
        let Outcome::Added(id) = receipt.wait().await.unwrap() else {
            panic!("未返回任务编号")
        };
        assert_eq!(repeated.wait().await, Ok(Outcome::Added(id)));
        assert_eq!(
            second.operation(receipt.id()).await.unwrap().phase(),
            receipt.phase()
        );
        assert_eq!(
            second.snapshot(id).await.unwrap().task.policy,
            SharePolicy::Unlimited
        );
        tasks.push(id);
    }
    assert_eq!(h.task_ids().await.unwrap(), tasks);
    shutdown(h, worker).await;
    assert_eq!(first.task_ids().await, Err(Error::Closed));

    let (h, worker) = f.open().await;
    let manager = h.management();
    for id in &tasks {
        assert_eq!(
            manager.snapshot(*id).await.unwrap().task.policy,
            SharePolicy::Unlimited
        );
    }
    let ratio = SharePolicy::Ratio(3.try_into().unwrap());
    for cmd in [
        Command::Policy(tasks[0], ratio),
        Command::Sharing(tasks[1], false),
    ] {
        manager.submit(cmd).await.unwrap().wait().await.unwrap();
    }
    shutdown(h, worker).await;

    let (h, worker) = f.open().await;
    let current = h.management();
    assert_eq!(current.snapshot(tasks[0]).await.unwrap().task.policy, ratio);
    let stopped = current.snapshot(tasks[1]).await.unwrap().task;
    assert_eq!(
        (stopped.policy, stopped.share),
        (SharePolicy::Unlimited, Share::Stopped)
    );
    assert_eq!(manager.snapshot(tasks[0]).await, Err(Error::Closed));
    shutdown(h, worker).await;
}
