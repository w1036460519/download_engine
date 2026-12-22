//! 使用真实的临时 SQLite 库和普通文件，模拟正常退出、突然丢失执行者以及文件替换。
#[path = "persistence/management.rs"]
mod management;
#[path = "common/pending.rs"]
mod pending;
#[path = "persistence/publication.rs"]
mod publication;
use download_kernel::{
    Download, EngineHandle, Error, Protocol, Share, SharePolicy, TaskId, TaskKey,
    controller::{Command, Config, OperationId, Outcome, Slots, Target},
    storage::{Checkpoint, Evidence},
    transfer::{DiskId, WindowConfig},
};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::{
    fs,
    ops::Range,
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
    fn block(&self, range: Range<u64>) -> Checkpoint {
        let data = &b"abcdefgh"[range.start as usize..range.end as usize];
        Checkpoint {
            path: self.file.clone(),
            range,
            sha256: Sha256::digest(data).into(),
            evidence: Evidence::BtV2 { root: [9; 32] },
        }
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
async fn durable_identity_intent_receipts_and_scopes_survive_restart() {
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
        h.operation(failed.id()).await.unwrap().wait().await,
        Err(Error::Unsupported)
    );
    assert_eq!(
        h.retry(pause, Command::Resume(Target::All)).await.err(),
        Some(Error::Conflict)
    );
    assert_eq!(
        h.retry(pause, Command::Pause(Target::All))
            .await
            .unwrap()
            .wait()
            .await,
        Ok(Outcome::Applied)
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
async fn unexpected_exit_recovers_only_synced_verified_ranges() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..8).await.unwrap();
    let block = f.block(4..8);
    h.checkpoint(&d, block.clone()).await.unwrap();
    h.checkpoint(&d, block.clone()).await.unwrap();
    assert_eq!(h.checkpoint(&d, f.block(1..7)).await, Err(Error::Conflict));
    assert_eq!(h.complete(&d).await, Err(Error::NotVerified));
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!((view.verified, view.recoverable), (8, 4));
    crash(w).await;
    assert!(d.is_cancelled());
    let (h, w) = f.open().await;
    assert_eq!(h.checkpoint(&d, f.block(0..4)).await, Err(Error::Stale));
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!((view.verified, view.recoverable), (4, 4));
    assert_eq!(h.checkpoints(id).await.unwrap(), vec![block]);
    assert_eq!(
        h.upload_ready(id, 0..4).await.err(),
        Some(Error::NotVerified)
    );
    drop(h.upload_ready(id, 4..8).await.unwrap());
    shutdown(h, w).await;
}

#[tokio::test]
async fn existing_checkpoint_file_keeps_the_saved_ranges_without_reading_contents() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..4)).await.unwrap();
    h.checkpoint(&d, f.block(4..8)).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    // 同路径内容变化、截短或变长均不作为恢复阶段撤销进度的依据。
    for changed in [b"ABCDefgh".as_slice(), b"ab", b"abcdefgh_extra"] {
        fs::write(&f.file, changed).unwrap();
        let (h, w) = f.open().await;
        let view = h.snapshot(id).await.unwrap().task;
        assert_eq!((view.download, view.recoverable), (Download::Completed, 8));
        h.management().prepare_task(id).await.unwrap();
        let prepared = h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (prepared.download, prepared.recoverable),
            (Download::Completed, 8)
        );
        assert_eq!(
            h.checkpoints(id).await.unwrap(),
            vec![f.block(0..4), f.block(4..8)]
        );
        assert_eq!(fs::read(&f.file).unwrap(), changed);
        shutdown(h, w).await;
    }
}

#[tokio::test]
async fn missing_checkpoint_file_is_forgotten_only_if_still_missing_at_dispatch() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    fs::rename(&f.file, &f.dest).unwrap();

    // 启动与读取任务列表不得清除断点，也不应创建占位文件。
    let (h, w) = f.open().await;
    assert_eq!(h.management().list().await.unwrap().len(), 1);
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert!(!f.file.exists());
    shutdown(h, w).await;

    // 文件在调度前重新出现时应按调度时的状态处理。
    let (h, w) = f.open().await;
    fs::rename(&f.dest, &f.file).unwrap();
    h.management().prepare_task(id).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(h.checkpoints(id).await.unwrap(), vec![f.block(0..8)]);
    shutdown(h, w).await;

    // 在启动后才移走文件，请求上传时也必须经过调度准备并撤销所有关联区间。
    let (h, w) = f.open().await;
    fs::rename(&f.file, &f.dest).unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(
        h.upload_ready(id, 0..4).await.err(),
        Some(Error::NotVerified)
    );
    assert!(h.checkpoints(id).await.unwrap().is_empty());
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (view.download, view.recoverable, view.shareable),
        (Download::Queued, 0, 0)
    );
    shutdown(h, w).await;

    // 已撤销的位图不能因文件重新出现而自动恢复。
    fs::rename(&f.dest, &f.file).unwrap();
    let (h, w) = f.open().await;
    h.management().prepare_task(id).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
    assert!(h.checkpoints(id).await.unwrap().is_empty());
    shutdown(h, w).await;
}

#[tokio::test]
async fn accepted_delete_is_replayed_before_admission_and_never_removes_user_files() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    let delete = h.submit(Command::Remove(id)).await.unwrap();
    d.cancelled().await;
    assert!(h.snapshot(id).await.unwrap().task.deleting);
    crash(w).await;
    drop(d);
    let (h, w) = f.open().await;
    assert!(h.task_ids().await.unwrap().is_empty());
    let fresh = f.create(&h, Protocol::Bt).await;
    assert_ne!(id, fresh);
    h.retry(delete.id(), Command::Remove(id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(h.task_ids().await.unwrap(), vec![fresh]);
    assert_eq!(h.snapshot(fresh).await.unwrap().task.recoverable, 0);
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    shutdown(h, w).await;
    let db = Connection::open(&f.db).unwrap();
    for table in ["files", "checkpoints", "pending_fs"] {
        assert_eq!(
            db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn interrupted_purge_waits_for_scheduling_and_finishes_without_an_operation_lookup() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let lease = h.download_ready(id).await.unwrap();
    h.checkpoint(&lease, f.block(0..8)).await.unwrap();
    let purge = h.submit(Command::Purge(id)).await.unwrap();
    lease.cancelled().await;
    // 等待清理意图的事务提交。持有 lease 阻止清理真正开始。
    assert!(h.snapshot(id).await.unwrap().task.deleting);
    crash(w).await;
    drop(lease);
    let (h, w) = f.open().await;
    assert!(h.snapshot(id).await.unwrap().task.deleting);
    assert_eq!(h.task_ids().await.unwrap(), vec![id]);
    shutdown(h, w).await;
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    let (h, w) = f.open().await;
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    h.management().resume_pending().await.unwrap();
    assert!(!f.file.exists());
    h.operation(purge.id()).await.unwrap().wait().await.unwrap();
    assert!(h.task_ids().await.unwrap().is_empty());
    shutdown(h, w).await;
}

#[tokio::test]
async fn finalization_drains_readers_and_never_overwrites_an_existing_file() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    let u = h.upload_ready(id, 0..4).await.unwrap();
    fs::write(&f.dest, b"other").unwrap();
    let rename = Command::Finalize(id, f.dest.clone());
    let r = h.submit(rename.clone()).await.unwrap();
    d.cancelled().await;
    u.cancelled().await;
    assert!(f.file.exists());
    drop((d, u));
    assert_eq!(r.wait().await, Err(Error::Conflict));
    assert_eq!(fs::read(&f.dest).unwrap(), b"other");
    fs::rename(&f.dest, f.dest.with_extension("bak")).unwrap();
    let op = apply(&h, rename.clone()).await;
    assert!(!f.file.exists());
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    h.retry(op, rename).await.unwrap().wait().await.unwrap();
    assert_eq!(
        h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(h.checkpoints(id).await.unwrap()[0].path, f.dest);
    drop(h.upload_ready(id, 0..8).await.unwrap());
    shutdown(h, w).await;
}

#[tokio::test]
async fn completed_share_ratio_and_uploaded_bytes_are_not_reset() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Ed2k).await;
    let d = h.download_ready(id).await.unwrap();
    let mut block = f.block(0..8);
    block.evidence = Evidence::Ed2k { part: [3; 16] };
    h.checkpoint(&d, block).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    apply(
        &h,
        Command::Policy(id, SharePolicy::Ratio(1.try_into().unwrap())),
    )
    .await;
    let up = h.upload_ready(id, 0..8).await.unwrap();
    let mut req = up
        .try_reserve(DiskId(1), 0..8, Instant::now() + Duration::from_secs(10))
        .unwrap();
    req.transfer(8, Ok).await.unwrap();
    drop((up, req));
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
async fn rejected_checkpoint_keeps_prior_transaction_and_does_not_publish_progress() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..4)).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    Connection::open(&f.db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_sync BEFORE INSERT ON checkpoints
         BEGIN SELECT RAISE(ABORT,'simulate full disk'); END;",
        )
        .unwrap();
    let (h, w) = f.open().await;
    let d = h.download_ready(id).await.unwrap();
    assert_eq!(h.checkpoint(&d, f.block(4..8)).await, Err(Error::Storage));
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 4);
    drop(d);
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.checkpoints(id).await.unwrap(), vec![f.block(0..4)]);
    shutdown(h, w).await;
}

#[tokio::test]
async fn unfinished_result_transaction_is_recovered_with_same_operation_id() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    shutdown(h, w).await;
    Connection::open(&f.db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_result BEFORE UPDATE ON operations
         BEGIN SELECT RAISE(ABORT,'simulate failed commit'); END;",
        )
        .unwrap();
    let (h, w) = f.open().await;
    let cmd = Command::Pause(Target::Task(id));
    let r = h.submit(cmd.clone()).await.unwrap();
    assert_eq!(r.wait().await, Err(Error::Storage));
    w.await.unwrap();
    assert_eq!(
        r.phase(),
        download_kernel::controller::Phase::Unconfirmed(Error::Storage)
    );
    {
        let db = Connection::open(&f.db).unwrap();
        let saved: Vec<u8> = db
            .query_row("SELECT state FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&saved).unwrap()["paused"],
            false
        );
        db.execute_batch("DROP TRIGGER fail_result").unwrap();
    }
    let (h, w) = f.open().await;
    assert!(h.snapshot(id).await.unwrap().task.paused);
    assert_eq!(
        h.retry(r.id(), cmd).await.unwrap().wait().await,
        Ok(Outcome::Applied)
    );
    shutdown(h, w).await;
}

#[tokio::test]
async fn publishing_before_manifest_commit_recovers_without_download_or_overwrite() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    Connection::open(&f.db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_publish BEFORE UPDATE ON files
         BEGIN SELECT RAISE(ABORT,'simulate failed manifest update'); END;",
        )
        .unwrap();
    let (h, w) = f.open().await;
    let command = Command::Finalize(id, f.dest.clone());
    let r = h.submit(command.clone()).await.unwrap();
    assert_eq!(r.wait().await, Err(Error::Storage));
    w.await.unwrap();
    assert_eq!(
        r.phase(),
        download_kernel::controller::Phase::Unconfirmed(Error::Storage)
    );
    assert!(!f.file.exists());
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
    Connection::open(&f.db)
        .unwrap()
        .execute_batch("DROP TRIGGER fail_publish")
        .unwrap();
    let (h, w) = f.open().await;
    h.retry(r.id(), command)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(h.checkpoints(id).await.unwrap()[0].path, f.dest);
    shutdown(h, w).await;
}

#[tokio::test]
async fn http_checkpoint_requires_strong_consistent_representation_and_matching_bytes() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Http).await;
    let d = h.download_ready(id).await.unwrap();
    assert_eq!(
        h.checkpoint(&d, f.block(0..4)).await,
        Err(Error::InvalidInput)
    );
    let block = |range, etag: &str| {
        let mut b = f.block(range);
        b.evidence = Evidence::Http {
            representation: "identity".into(),
            strong_etag: etag.into(),
        };
        b
    };
    for tag in ["", "W/\"etag\"", "plain", "\"invalid\nvalue\""] {
        assert_eq!(
            h.checkpoint(&d, block(0..4, tag)).await,
            Err(Error::InvalidInput)
        );
    }
    let mut bad = block(0..4, "\"v1\"");
    bad.sha256[0] ^= 1;
    assert_eq!(h.checkpoint(&d, bad).await, Err(Error::FileChanged));
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
    h.checkpoint(&d, block(0..4, "\"v1\"")).await.unwrap();
    assert_eq!(
        h.checkpoint(&d, block(4..8, "\"v2\"")).await,
        Err(Error::Conflict)
    );
    drop(d);
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(
        h.checkpoints(id).await.unwrap(),
        vec![block(0..4, "\"v1\"")]
    );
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
    assert_eq!(
        h.operation(new).await.unwrap().wait().await,
        Ok(Outcome::Applied)
    );
    assert!(!h.snapshot(id).await.unwrap().task.paused);
    shutdown(h, w).await;
}

#[tokio::test]
async fn changed_content_before_completion_withdraws_all_upload_permissions() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    let u = h.upload_ready(id, 0..4).await.unwrap();
    fs::write(&f.file, b"modified").unwrap();
    assert_eq!(h.complete(&d).await, Err(Error::FileChanged));
    assert!(d.is_cancelled() && u.is_cancelled());
    drop((d, u));
    assert!(h.checkpoints(id).await.unwrap().is_empty());
    assert_eq!(
        h.upload_ready(id, 0..1).await.err(),
        Some(Error::NotVerified)
    );
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
    shutdown(h, w).await;
}

#[tokio::test]
async fn unavailable_destination_does_not_block_reopening_other_tasks() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    h.checkpoint(&d, f.block(0..8)).await.unwrap();
    drop(d);
    let receipt = h
        .submit(Command::Finalize(id, f.dest.join("missing").join("file")))
        .await
        .unwrap();
    assert_eq!(receipt.wait().await, Err(Error::Storage));
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    let other = f.create(&h, Protocol::Http).await;
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.task_ids().await.unwrap(), vec![id, other]);
    apply(&h, Command::Finalize(id, f.dest.clone())).await;
    shutdown(h, w).await;
}

#[tokio::test]
async fn abrupt_process_exit_restores_committed_ranges_only() {
    // 子进程直接退出，故意不执行析构、补存和正常关机。父进程仍持有临时目录的清理权。
    const CHILD: &str = "DOWNLOAD_KERNEL_CRASH_TEST_CHILD_DIRECTORY";
    if let Some(dir) = std::env::var_os(CHILD) {
        let dir = PathBuf::from(dir);
        let (h, _worker) = EngineHandle::open(config(), dir.join("kernel.sqlite"))
            .await
            .unwrap();
        let r = h
            .submit(Command::Add {
                key: TaskKey {
                    protocol: Protocol::Ed2k,
                    fingerprint: "child".into(),
                    destination: "file".into(),
                },
                size: 8,
                paused: false,
            })
            .await
            .unwrap();
        let Outcome::Added(id) = r.wait().await.unwrap() else {
            panic!()
        };
        let d = h.download_ready(id).await.unwrap();
        h.checkpoint(
            &d,
            Checkpoint {
                path: dir.join("片段.part"),
                range: 0..4,
                sha256: Sha256::digest(b"abcd").into(),
                evidence: Evidence::Ed2k { part: [4; 16] },
            },
        )
        .await
        .unwrap();
        h.verified(&d, 4..8).await.unwrap();
        apply(&h, Command::Sharing(id, false)).await;
        std::process::exit(23);
    }
    let f = Fixture::new();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "abrupt_process_exit_restores_committed_ranges_only",
            "--nocapture",
        ])
        .env(CHILD, f.db.parent().unwrap())
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(23),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let (h, w) = f.open().await;
    let ids = h.task_ids().await.unwrap();
    assert_eq!(ids.len(), 1);
    let snapshot = h.snapshot(ids[0]).await.unwrap().task;
    assert_eq!(
        (snapshot.verified, snapshot.recoverable, snapshot.share),
        (4, 4, Share::Stopped)
    );
    assert_eq!(h.active().await.unwrap().downloads, 0);
    assert_eq!(h.window_usage().bytes, 0);
    shutdown(h, w).await;
}

#[tokio::test]
async fn manifest_rejects_the_database_path_and_overlapping_checkpoints() {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    let mut database = f.block(0..8);
    database.path = f.db.clone();
    assert_eq!(h.checkpoint(&d, database).await, Err(Error::Conflict));
    for range in [6..8, 0..2, 4..6, 2..4] {
        h.checkpoint(&d, f.block(range)).await.unwrap();
    }
    assert_eq!(h.checkpoint(&d, f.block(1..7)).await, Err(Error::Conflict));
    h.complete(&d).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    let (h, w) = f.open().await;
    h.management().prepare_task(id).await.unwrap();
    let task = h.snapshot(id).await.unwrap().task;
    assert_eq!((task.download, task.recoverable), (Download::Completed, 8));
    assert_eq!(
        h.checkpoints(id).await.unwrap(),
        vec![f.block(0..2), f.block(2..4), f.block(4..6), f.block(6..8)]
    );
    shutdown(h, w).await;
}

// 用独立运行时控制阻塞线程池。模拟存储工作排队，不能用 SQLite 写锁代替，库的 busy_timeout 为零。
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
                h.operation(op).await.unwrap().wait().await,
                Ok(Outcome::Applied)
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
