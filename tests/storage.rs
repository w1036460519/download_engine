//! K7 通过真实临时文件验证布局、窗口、撤权和路径归属。每个测试使用独立任务库。
use download_kernel::{
    Direction, Download, EngineHandle, Error, Limit,
    Protocol::{self, *},
    Scope, Share, SharePolicy, TaskId, TaskKey,
    controller::{Command, Config, Lease, Outcome, Slots, UploadBuffer},
    storage::{Checkpoint, Entry, Evidence, Layout, Unit},
    transfer::{DiskId, WindowConfig},
};
use sha2::{Digest, Sha256};
use std::{fs, ops::Range, path::PathBuf, time::Duration};
use tempfile::TempDir;
use tokio::{task::JoinHandle, time::Instant};

#[path = "storage/evidence.rs"]
mod evidence;
#[path = "storage/parts.rs"]
mod parts;
#[path = "common/pending.rs"]
mod pending;
#[path = "storage/recovery.rs"]
mod recovery;

struct Store(TempDir);
impl Store {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }
    async fn open(&self) -> (EngineHandle, JoinHandle<()>) {
        self.try_open().await.unwrap()
    }
    async fn try_open(&self) -> Result<(EngineHandle, JoinHandle<()>), Error> {
        Self::open_at(self.path("tasks.db")).await
    }
    async fn open_at(path: PathBuf) -> Result<(EngineHandle, JoinHandle<()>), Error> {
        EngineHandle::open(
            Config {
                slots: Slots {
                    downloads: 4,
                    uploads: 3,
                },
                windows: WindowConfig {
                    requests: 8,
                    task_requests: 4,
                    bytes: 256,
                    disk_jobs: 4,
                    disk_high: 128,
                    disk_low: 32,
                },
                queue_capacity: 32.try_into().unwrap(),
                completed_history: 16.try_into().unwrap(),
            },
            path,
        )
        .await
    }
    fn selected(&self, name: &str, length: u64, share: bool) -> Entry {
        Entry::Selected {
            path: self.path(name),
            length,
            share,
        }
    }
}

fn add(p: Protocol, name: &str, layout: Layout) -> Command {
    Command::AddLayout {
        key: TaskKey {
            protocol: p,
            fingerprint: name.into(),
            destination: name.into(),
        },
        layout,
        paused: false,
    }
}
async fn apply(h: &EngineHandle, command: Command) -> Result<Outcome, Error> {
    h.submit(command).await?.wait().await
}
async fn create(h: &EngineHandle, command: Command) -> TaskId {
    let Outcome::Added(id) = apply(h, command).await.unwrap() else {
        panic!()
    };
    id
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(15)
}
async fn close(h: EngineHandle, w: JoinHandle<()>) {
    assert_eq!(h.window_usage().bytes, 0);
    h.shutdown().await.unwrap();
    w.await.unwrap();
}
// 调度前的快照由任务库独立给出。仅在显式准备任务或申请实际读写时检查文件。
async fn prepare(h: &EngineHandle, id: TaskId, saved: u64) -> Result<(), Error> {
    let view = h.snapshot(id).await.unwrap();
    assert!(!view.recovery_blocked);
    assert_eq!(view.task.recoverable, saved);
    h.management().prepare_task(id).await
}

async fn write(h: &EngineHandle, d: &Lease, start: u64, data: &[u8]) -> Result<(), Error> {
    let mut request = d.try_reserve(DiskId(1), start..start + data.len() as u64, deadline())?;
    request.transfer(data.len(), Ok).await.unwrap();
    h.write(request, data.to_vec()).await
}
fn v1(start: u64, data: &[u8]) -> Unit {
    Unit {
        range: start..start + data.len() as u64,
        sha256: Sha256::digest(data).into(),
        evidence: Evidence::BtV1 {
            piece: sha1::Sha1::digest(data).into(),
        },
    }
}
async fn buffer(h: &EngineHandle, id: TaskId, range: Range<u64>) -> UploadBuffer {
    let up = h.upload_ready(id, range.clone()).await.unwrap();
    let r = up.try_reserve(DiskId(1), range, deadline()).unwrap();
    h.read_upload(r).await.unwrap()
}

// 快速恢复只信任本地进度，第一次实际预读须核对涉及的整片，不能把错误数据交给网络层。
async fn reject_stale_upload(h: &EngineHandle, id: TaskId, range: Range<u64>) {
    let up = h.upload_ready(id, range.clone()).await.unwrap();
    let r = up.try_reserve(DiskId(1), range, deadline()).unwrap();
    assert_eq!(h.read_upload(r).await.err(), Some(Error::FileChanged));
    assert_eq!(h.snapshot(id).await.unwrap().task.uploaded, 0);
}

async fn single(f: &Store, h: &EngineHandle) -> TaskId {
    let id = create(
        h,
        add(
            Bt,
            "single",
            Layout::Files(vec![f.selected("out", 8, true)]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(h, &d, 0, b"abcdefgh").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcdefgh")).await.unwrap();
    h.complete(&d).await.unwrap();
    id
}

async fn pair(f: &Store, h: &EngineHandle) -> TaskId {
    let id = create(
        h,
        add(
            Bt,
            "pair",
            Layout::Files(vec![
                f.selected("left", 4, true),
                f.selected("right", 4, true),
            ]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(h, &d, 0, b"abcdefgh").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcdefgh")).await.unwrap();
    h.complete(&d).await.unwrap();
    id
}

#[tokio::test]
async fn multi_file_claims_reject_the_same_path_and_hold_it_until_removed() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = pair(&f, &h).await;
    let legacy = create(
        &h,
        Command::Add {
            key: TaskKey {
                protocol: Bt,
                fingerprint: "legacy".into(),
                destination: "legacy".into(),
            },
            size: 4,
            paused: false,
        },
    )
    .await;
    let d = h.download_ready(legacy).await.unwrap();
    let unit = v1(0, b"abcd");
    let checkpoint = Checkpoint {
        path: f.path("./left"),
        range: unit.range,
        sha256: unit.sha256,
        evidence: unit.evidence,
    };
    assert_eq!(h.checkpoint(&d, checkpoint).await, Err(Error::Conflict));
    assert!(h.checkpoints(legacy).await.unwrap().is_empty());
    drop(d);
    fs::rename(f.path("left"), f.path("moved")).unwrap();
    let new = add(Bt, "new", Layout::Files(vec![f.selected("left", 8, true)]));
    assert_eq!(apply(&h, new.clone()).await, Err(Error::Conflict));
    apply(&h, Command::Remove(id)).await.unwrap();
    create(&h, new).await;
    assert_eq!(fs::read(f.path("moved")).unwrap(), b"abcd");
    assert_eq!(fs::read(f.path("right")).unwrap(), b"efgh");
    close(h, w).await;
}

// 文件系统的修改时间精度可能比测试执行间隔粗，显式改动时间以稳定复现缓存失效。
fn write_with_changed_mtime(path: &std::path::Path, data: &[u8]) {
    fs::write(path, data).unwrap();
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .unwrap();
}

#[tokio::test]
async fn cached_subrange_requires_both_files_of_the_verified_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = pair(&f, &h).await;
    let mut data = buffer(&h, id, 4..8).await;
    fs::rename(f.path("left"), f.path("moved")).unwrap();
    write_with_changed_mtime(&f.path("left"), b"abcX");
    let err = data.send(|_| panic!("跨文件片已撤权")).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    drop(data);
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 0);
    close(h, w).await;
}

#[tokio::test]
async fn purge_skips_an_unsafe_first_entry_and_still_cleans_the_rest() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = pair(&f, &h).await;
    fs::rename(f.path("left"), f.path("moved")).unwrap();
    fs::create_dir(f.path("left")).unwrap();
    fs::write(f.path("left/child"), b"external").unwrap();
    assert_eq!(apply(&h, Command::Purge(id)).await, Ok(Outcome::Applied));
    assert!(!f.path("right").exists());
    assert_eq!(fs::read(f.path("left/child")).unwrap(), b"external");
    assert_eq!(fs::read(f.path("moved")).unwrap(), b"abcd");
    assert_eq!(h.snapshot(id).await.err(), Some(Error::Missing));
    close(h, w).await;
}

fn inject_commit_failure(f: &Store, enabled: bool) {
    let sql = if enabled {
        "CREATE TRIGGER stop_commit BEFORE UPDATE ON operations
         BEGIN SELECT RAISE(ABORT,'failed command commit'); END;"
    } else {
        "DROP TRIGGER stop_commit"
    };
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

#[tokio::test]
async fn staged_files_and_interrupted_cleanup_replay_under_original_operation_ids() {
    let f = Store::new();
    let (h, w) = f.open().await;
    close(h, w).await;
    inject_commit_failure(&f, true);
    let (h, w) = f.open().await;
    let create = h
        .submit(add(
            Bt,
            "pair",
            Layout::Files(vec![
                f.selected("left", 4, true),
                f.selected("right", 4, true),
            ]),
        ))
        .await
        .unwrap();
    assert_eq!(create.wait().await, Err(Error::Storage));
    w.await.unwrap();
    assert!(f.path("left").exists() && f.path("right").exists());
    inject_commit_failure(&f, false);
    let (h, w) = f.open().await;
    assert!(h.task_ids().await.unwrap().is_empty());
    let Outcome::Added(id) = h
        .operation(create.id())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap()
    else {
        panic!("创建回执缺少任务编号");
    };
    assert_eq!(h.task_ids().await.unwrap(), vec![id]);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcdefgh").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcdefgh")).await.unwrap();
    drop(d);
    close(h, w).await;
    inject_commit_failure(&f, true);
    let (h, w) = f.open().await;
    let purge = h.submit(Command::Purge(id)).await.unwrap();
    assert_eq!(purge.wait().await, Err(Error::Storage));
    w.await.unwrap();
    assert!(!f.path("left").exists() && !f.path("right").exists());
    inject_commit_failure(&f, false);
    let (h, w) = f.open().await;
    assert_eq!(h.task_ids().await.unwrap(), vec![id]);
    assert!(h.snapshot(id).await.unwrap().task.deleting);
    assert_eq!(
        h.operation(purge.id()).await.unwrap().wait().await,
        Ok(Outcome::Applied)
    );
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test]
async fn inconsistent_cached_permissions_or_missing_claims_fail_before_recovery() {
    let f = Store::new();
    let (h, w) = f.open().await;
    pair(&f, &h).await;
    close(h, w).await;
    let original = {
        let db = rusqlite::Connection::open(f.path("tasks.db")).unwrap();
        let original: Vec<u8> = db
            .query_row("SELECT state FROM tasks", [], |row| row.get(0))
            .unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
        value["manifest"]["layout"]["Files"][0]["Selected"]["share"] = false.into();
        db.execute(
            "UPDATE tasks SET state=?1",
            [serde_json::to_vec(&value).unwrap()],
        )
        .unwrap();
        original
    };
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    {
        let db = rusqlite::Connection::open(f.path("tasks.db")).unwrap();
        db.execute("UPDATE tasks SET state=?1", [original]).unwrap();
        db.execute("DELETE FROM layout_claims", []).unwrap();
    }
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(f.path("left")).unwrap(), b"abcd");
    assert_eq!(fs::read(f.path("right")).unwrap(), b"efgh");
}

#[tokio::test]
async fn recovery_keeps_recorded_progress_but_never_grants_appended_content() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    close(h, w).await;
    fs::write(f.path("out"), b"abcdefgh-extra").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(h.download_ready(id).await.err(), Some(Error::Completed));
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!((t.verified, t.shareable, t.recoverable), (8, 8, 8));
    assert_eq!(t.download, Download::Completed);
    assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"abcdefgh")]);
    assert_eq!(
        h.upload_ready(id, 8..9).await.err(),
        Some(Error::NotVerified)
    );
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh-extra");
    close(h, w).await;
}

#[tokio::test]
async fn cross_file_private_tail_and_padding_never_count_as_selected_or_leak() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let cmd = add(
        Bt,
        "mixed",
        Layout::Files(vec![
            Entry::Private {
                path: f.path("scratch"),
                length: 2,
            },
            f.selected("a", 3, true),
            Entry::Padding(3),
            f.selected("b", 2, true),
            f.selected("empty", 0, true),
        ]),
    );
    let id = create(&h, cmd.clone()).await;
    assert_eq!(create(&h, cmd).await, id);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 8, b"LO").await.unwrap();
    write(&h, &d, 0, b"abHEL").await.unwrap();
    assert_eq!(write(&h, &d, 5, b"000").await, Err(Error::InvalidInput));
    h.verify_unit(&d, v1(0, b"abHEL")).await.unwrap();
    assert_eq!(h.complete(&d).await, Err(Error::NotVerified));
    assert_eq!(
        h.upload_ready(id, 2..5).await.err(),
        Some(Error::NotVerified)
    );
    h.verify_unit(&d, v1(5, b"\0\0\0LO")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (
            t.size,
            t.selected_size,
            t.verified,
            t.recoverable,
            t.shareable
        ),
        (10, Some(5), 5, 5, 2)
    );
    assert_eq!(fs::read(f.path("scratch")).unwrap(), b"ab");
    assert_eq!(fs::read(f.path("a")).unwrap(), b"HEL");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"LO");
    assert!(fs::read(f.path("empty")).unwrap().is_empty());
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.units(id).await.unwrap().len(), 2);
    assert_eq!(
        h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    for r in [0..2, 2..5, 5..8, 7..9] {
        assert_eq!(h.upload_ready(id, r).await.err(), Some(Error::NotVerified));
    }
    apply(
        &h,
        Command::Policy(id, SharePolicy::Ratio(1.try_into().unwrap())),
    )
    .await
    .unwrap();
    for expected in [2, 2, 1] {
        let mut r = buffer(&h, id, 8..10).await;
        assert_eq!(
            r.send(|data| {
                assert_eq!(data, &b"LO"[..expected]);
                Ok(data.len())
            })
            .await
            .unwrap(),
            expected
        );
    }
    let stopped = h.snapshot(id).await.unwrap().task;
    assert_eq!(stopped.share, Share::TargetReached);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(h.snapshot(id).await.unwrap().task.served, stopped.served);
    tokio::time::resume();
    close(h, w).await;
}

#[tokio::test]
async fn bad_piece_retries_and_sealed_units_cannot_be_overwritten() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "private",
            Layout::Files(vec![f.selected("a", 3, false), f.selected("b", 3, true)]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    assert_eq!(h.verified(&d, 0..6).await, Err(Error::Unsupported));
    assert_eq!(
        h.verify_unit(&d, v1(0, b"abcdef")).await,
        Err(Error::NotVerified)
    );
    write(&h, &d, 0, b"abcdef").await.unwrap();
    let mut bad = v1(0, b"abcdef");
    bad.evidence = Evidence::BtV1 { piece: [0; 20] };
    assert_eq!(h.verify_unit(&d, bad).await, Err(Error::NotVerified));
    assert!(h.units(id).await.unwrap().is_empty());
    write(&h, &d, 0, b"abc").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcdef")).await.unwrap();
    assert_eq!(write(&h, &d, 2, b"X").await, Err(Error::Conflict));
    assert_eq!(
        h.upload_ready(id, 3..6).await.err(),
        Some(Error::NotVerified)
    );
    h.complete(&d).await.unwrap();
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!((t.verified, t.shareable), (6, 0));
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn unknown_http_stream_has_no_recovery_until_eof_and_zero_is_a_known_size() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let stream = create(&h, add(Http, "unknown", Layout::Stream(f.path("stream")))).await;
    let empty = create(
        &h,
        add(
            Http,
            "empty",
            Layout::Files(vec![f.selected("empty", 0, false)]),
        ),
    )
    .await;
    assert_eq!(h.snapshot(stream).await.unwrap().task.selected_size, None);
    assert_eq!(h.snapshot(empty).await.unwrap().task.selected_size, Some(0));
    let d = h.download_ready(empty).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    let d = h.download_ready(stream).await.unwrap();
    assert_eq!(write(&h, &d, 3, b"gap").await, Err(Error::Conflict));
    write(&h, &d, 0, b"discarded").await.unwrap();
    let progress = h.snapshot(stream).await.unwrap().task;
    assert_eq!(
        (progress.written, progress.verified, progress.recoverable),
        (9, 0, 0)
    );
    drop(d);
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(
        h.snapshot(empty).await.unwrap().task.download,
        Download::Completed
    );
    let t = h.snapshot(stream).await.unwrap().task;
    assert_eq!((t.selected_size, t.recoverable), (None, 0));
    let d = h.download_ready(stream).await.unwrap();
    write(&h, &d, 0, b"xy").await.unwrap();
    write(&h, &d, 2, b"z").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    assert_eq!(fs::read(f.path("stream")).unwrap(), b"xyz");
    close(h, w).await;
    let (h, w) = f.open().await;
    let t = h.snapshot(stream).await.unwrap().task;
    assert_eq!(
        (t.selected_size, t.recoverable, t.download),
        (Some(3), 3, Download::Completed)
    );
    close(h, w).await;
}

#[tokio::test]
async fn changed_mtime_revokes_already_buffered_upload_before_callback() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    let mut data = buffer(&h, id, 0..8).await;
    assert_eq!(
        data.send(|b| {
            assert_eq!(b, b"abcdefgh");
            Ok(3)
        })
        .await
        .unwrap(),
        3
    );
    assert_eq!(data.remaining(), 5);
    fs::rename(f.path("out"), f.path("old")).unwrap();
    write_with_changed_mtime(&f.path("out"), b"abcdefgh");
    let err = data
        .send(|_| panic!("已撤权缓存不能发出"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    data.cancelled().await;
    drop(data);
    let t = h.snapshot(id).await.unwrap().task;
    // 旧预读凭证失效，重新读取并校验通过后才允许新凭证上传同一内容。
    assert_eq!((t.uploaded, t.verified, t.shareable), (3, 8, 8));
    assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"abcdefgh")]);
    drop(h.upload_ready(id, 0..8).await.unwrap());
    close(h, w).await;
}

#[tokio::test]
async fn upload_rechecks_contents_after_bandwidth_wait_and_returns_tokens() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    let mut data = buffer(&h, id, 0..8).await;
    let bw = h.bandwidth();
    let scope = Scope::Direction(Direction::Upload);
    bw.set_limit(scope, Limit::Blocked);
    let mut send = Box::pin(data.send(|_| panic!("限速等待期间文件已被替换")));
    tokio::select! {
        biased;
        _ = &mut send => panic!("没有额度时应等待"),
        _ = tokio::task::yield_now() => {}
    }
    fs::rename(f.path("out"), f.path("other")).unwrap();
    write_with_changed_mtime(&f.path("out"), b"replaced");
    bw.set_limit(scope, Limit::Unlimited);
    assert_eq!(
        send.await.unwrap_err().kind(),
        std::io::ErrorKind::Interrupted
    );
    assert_eq!((bw.usage(scope).held, bw.usage(scope).transferred), (0, 0));
    assert_eq!(h.snapshot(id).await.unwrap().task.uploaded, 0);
    drop(data);
    close(h, w).await;
}

#[tokio::test]
async fn prefetch_does_not_keep_controller_alive_after_last_handle_drops() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    let data = buffer(&h, id, 0..8).await;
    drop(h);
    tokio::time::timeout_at(deadline(), data.cancelled())
        .await
        .unwrap();
    drop(data);
    w.await.unwrap();
}

#[tokio::test]
async fn ed2k_uploads_verified_units_while_downloading_and_after_completion() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Ed2k,
            "ed2k",
            Layout::Files(vec![f.selected("part", 6, true)]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(0, &b"abcd"[..]), (4, &b"ef"[..])] {
        write(&h, &d, start, bytes).await.unwrap();
        let mut unit = v1(start, bytes);
        // 这里使用短区间验证存储层，标准片长与空片边界由 E1 单独验证。
        unit.evidence = Evidence::Ed2k {
            part: md4::Md4::digest(bytes).into(),
        };
        h.verify_unit(&d, unit).await.unwrap();
        if start == 0 {
            assert_eq!(
                h.upload_ready(id, 3..5).await.err(),
                Some(Error::NotVerified)
            );
            let up = h.upload_ready(id, 0..4).await.unwrap();
            let mut window = up.try_reserve(DiskId(1), 0..4, deadline()).unwrap();
            assert_eq!(
                window.transfer(4, Ok).await.unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
            let mut data = h.read_upload(window).await.unwrap();
            data.send(|b| {
                assert_eq!(b, b"abcd");
                Ok(b.len())
            })
            .await
            .unwrap();
        }
    }
    h.complete(&d).await.unwrap();
    drop(d);
    let mut data = buffer(&h, id, 4..6).await;
    data.send(|b| {
        assert_eq!(b, b"ef");
        Ok(b.len())
    })
    .await
    .unwrap();
    drop(data);
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (t.uploaded, t.shareable, t.policy),
        (6, 6, SharePolicy::Unlimited)
    );
    close(h, w).await;
}

#[tokio::test]
async fn purge_drains_reads_and_only_removes_owned_paths() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    let data = buffer(&h, id, 0..8).await;
    fs::write(f.path("unrelated"), b"keep").unwrap();
    let r = h.submit(Command::Purge(id)).await.unwrap();
    data.cancelled().await;
    assert!(f.path("out").exists());
    drop(data);
    r.wait().await.unwrap();
    assert!(!f.path("out").exists());
    assert_eq!(fs::read(f.path("unrelated")).unwrap(), b"keep");
    let next = single(&f, &h).await;
    apply(&h, Command::Remove(next)).await.unwrap();
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[tokio::test]
async fn purge_does_not_retry_an_unsafe_path_or_remove_a_later_user_file() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    fs::rename(f.path("out"), f.path("owned")).unwrap();
    fs::create_dir(f.path("out")).unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(f.path("out").is_dir());
    close(h, w).await;
    fs::remove_dir(f.path("out")).unwrap();
    fs::write(f.path("out"), b"new content at same path").unwrap();
    let (h, w) = f.open().await;
    assert!(h.task_ids().await.unwrap().is_empty());
    assert_eq!(h.download_ready(id).await.err(), Some(Error::Missing));
    assert_eq!(apply(&h, Command::Purge(id)).await, Err(Error::Missing));
    assert_eq!(
        fs::read(f.path("out")).unwrap(),
        b"new content at same path"
    );
    assert_eq!(fs::read(f.path("owned")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn purge_never_follows_a_symlink_replacing_the_registered_file() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    fs::rename(f.path("out"), f.path("original")).unwrap();
    std::os::unix::fs::symlink(f.path("original"), f.path("out")).unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(h.task_ids().await.unwrap().is_empty());
    assert!(f.path("out").is_symlink());
    assert_eq!(fs::read(f.path("original")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[tokio::test]
async fn publication_waits_for_the_last_prefetch_then_rebinds_reads_and_cleanup() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "rename",
            Layout::Files(vec![f.selected("tmp", 5, true)]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcde").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcde")).await.unwrap();
    drop(d);
    let mut cache = buffer(&h, id, 0..5).await;
    let receipt = h
        .submit(Command::Finalize(id, f.path("dest")))
        .await
        .unwrap();
    cache.cancelled().await;
    assert!(f.path("tmp").exists());
    assert!(!f.path("dest").exists());
    assert!(cache.send(|_| panic!("已撤销")).await.is_err());
    drop(cache);
    receipt.wait().await.unwrap();
    assert!(!f.path("tmp").exists());
    assert_eq!(fs::read(f.path("dest")).unwrap(), b"abcde");
    drop(buffer(&h, id, 0..5).await);
    close(h, w).await;
    let (h, w) = f.open().await;
    let mut upload = buffer(&h, id, 2..5).await;
    upload
        .send(|data| {
            assert_eq!(data, b"cde");
            Ok(data.len())
        })
        .await
        .unwrap();
    drop(upload);
    fs::write(f.path("tmp"), b"unrelated").unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert_eq!(fs::read(f.path("tmp")).unwrap(), b"unrelated");
    assert!(!f.path("dest").exists());
    close(h, w).await;
}

#[tokio::test]
async fn failed_add_does_not_truncate_files_and_reopen_keeps_task_identity() {
    let f = Store::new();
    let (h, w) = f.open().await;
    fs::write(f.path("taken"), b"original").unwrap();
    let conflict = add(
        Bt,
        "s",
        Layout::Files(vec![
            f.selected("unused", 8, true),
            f.selected("taken", 8, true),
        ]),
    );
    assert_eq!(apply(&h, conflict).await, Err(Error::Conflict));
    assert!(!f.path("unused").exists());
    assert_eq!(fs::read(f.path("taken")).unwrap(), b"original");
    let id = create(
        &h,
        Command::Add {
            key: TaskKey {
                protocol: Http,
                fingerprint: "http".into(),
                destination: "http".into(),
            },
            size: 9,
            paused: true,
        },
    )
    .await;
    close(h, w).await;
    let (h, w) = f.open().await;
    assert!(h.snapshot(id).await.unwrap().task.paused);
    assert_eq!(h.task_ids().await.unwrap(), vec![id]);
    let managed = single(&f, &h).await;
    assert_eq!(h.units(managed).await.unwrap().len(), 1);
    close(h, w).await;
}

#[tokio::test]
async fn timed_sharing_resumes_from_saved_service_time_without_charging_downtime() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    apply(
        &h,
        Command::Policy(id, SharePolicy::Seconds(20.try_into().unwrap())),
    )
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    h.set_online(false).await.unwrap();
    let saved = h.snapshot(id).await.unwrap().task.served;
    assert!(saved >= Duration::from_secs(5));
    tokio::time::resume();
    close(h, w).await;
    let (h, w) = f.open().await;
    let restored = h.snapshot(id).await.unwrap().task.served;
    assert!(restored >= saved && restored < saved + Duration::from_secs(2));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(25)).await;
    assert_eq!(h.snapshot(id).await.unwrap().task.served, restored);
    tokio::time::resume();
    let cache = buffer(&h, id, 0..8).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(16)).await;
    cache.cancelled().await;
    tokio::time::resume();
    drop(cache);
    let view = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (view.share, view.served),
        (Share::TargetReached, Duration::from_secs(20))
    );
    close(h, w).await;
}
