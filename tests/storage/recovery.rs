//! 故障只注入已经关库的临时目录。恢复时核对进度、分享许可和用户文件。
use super::*;

fn execute(f: &Store, sql: &str) {
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

#[tokio::test]
async fn failed_purge_intent_preserves_the_task_and_files_after_draining() {
    use download_kernel::controller::{Phase, Target};
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    close(h, w).await;
    // 只拒绝清理意图落库，普通任务变更和命令回执仍能提交。
    execute(
        &f,
        r#"CREATE TRIGGER fail_purge BEFORE UPDATE OF state ON tasks
           WHEN instr(CAST(NEW.state AS TEXT), '"purging":true') > 0
           BEGIN SELECT RAISE(ABORT, 'purge unavailable'); END;"#,
    );
    let (h, w) = f.open().await;
    let lease = h.upload_ready(id, 0..4).await.unwrap();
    let receipt = h.submit(Command::Purge(id)).await.unwrap();
    lease.cancelled().await;
    let task = h.snapshot(id).await.unwrap().task;
    assert!(task.paused && task.deleting);
    assert_eq!(receipt.phase(), Phase::Draining);
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh");
    drop(lease);
    assert_eq!(receipt.wait().await, Err(Error::Storage));
    let task = h.snapshot(id).await.unwrap().task;
    assert!(task.paused && !task.deleting);
    assert_eq!(task.recoverable, 8);
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh");
    apply(&h, Command::Resume(Target::Task(id))).await.unwrap();
    drop(h.upload_ready(id, 0..4).await.unwrap());
    apply(&h, Command::Remove(id)).await.unwrap();
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[tokio::test]
async fn invalid_layouts_do_not_consume_names_or_create_tasks() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let left = f.selected("left", 4, true);
    for (p, layout, error) in [
        (Bt, Layout::Files(vec![]), Error::InvalidInput),
        (
            Bt,
            Layout::Files(vec![Entry::Padding(4)]),
            Error::InvalidInput,
        ),
        (
            Bt,
            Layout::Files(vec![left.clone(), Entry::Padding(u64::MAX)]),
            Error::InvalidInput,
        ),
        (Ed2k, Layout::Stream(f.path("left")), Error::Unsupported),
        (
            Http,
            Layout::Files(vec![left.clone(), f.selected("right", 4, true)]),
            Error::Unsupported,
        ),
        (
            Ed2k,
            Layout::Files(vec![left, f.selected("right", 4, true)]),
            Error::Unsupported,
        ),
    ] {
        assert_eq!(apply(&h, add(p, "invalid", layout)).await, Err(error));
        assert!(!f.path("left").exists() && !f.path("right").exists());
        assert!(h.task_ids().await.unwrap().is_empty());
    }
    pair(&f, &h).await;
    close(h, w).await;
}

#[tokio::test]
async fn failure_after_first_file_creation_undoes_only_owned_empty_files() {
    let f = Store::new();
    let (h, w) = f.open().await;
    fs::write(f.path("other"), b"user data").unwrap();
    // 路径字符串有效，但最后一项的单个路径分量超过文件系统限制。
    let cmd = add(
        Bt,
        "pair",
        Layout::Files(vec![
            f.selected("left", 1, true),
            f.selected(&"x".repeat(512), 1, true),
        ]),
    );
    assert!(apply(&h, cmd).await.is_err());
    assert!(!f.path("left").exists());
    assert_eq!(fs::read(f.path("other")).unwrap(), b"user data");
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test]
async fn failed_staging_transaction_releases_both_empty_paths() {
    let f = Store::new();
    let (h, w) = f.open().await;
    close(h, w).await;
    execute(
        &f,
        "CREATE TRIGGER stop_stage BEFORE INSERT ON staged_layouts
                BEGIN SELECT RAISE(ABORT,'failed staging'); END;",
    );
    let (h, w) = f.open().await;
    let cmd = add(
        Bt,
        "pair",
        Layout::Files(vec![
            f.selected("left", 1, true),
            f.selected("right", 1, true),
        ]),
    );
    assert_eq!(apply(&h, cmd).await, Err(Error::Storage));
    assert!(!f.path("left").exists() && !f.path("right").exists());
    drop(h);
    w.await.unwrap();
}

#[tokio::test]
async fn staged_file_with_new_user_bytes_is_never_adopted_on_replay() {
    let f = Store::new();
    let (h, w) = f.open().await;
    close(h, w).await;
    inject_commit_failure(&f, true);
    let (h, w) = f.open().await;
    let op = h
        .submit(add(
            Bt,
            "file",
            Layout::Files(vec![f.selected("out", 8, true)]),
        ))
        .await
        .unwrap();
    assert_eq!(op.wait().await, Err(Error::Storage));
    w.await.unwrap();
    drop(h);
    inject_commit_failure(&f, false);
    fs::write(f.path("out"), b"new user data").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(
        h.operation(op.id()).await.unwrap().wait().await,
        Err(Error::FileChanged)
    );
    assert!(h.task_ids().await.unwrap().is_empty());
    assert_eq!(fs::read(f.path("out")).unwrap(), b"new user data");
    close(h, w).await;
}

async fn invalid_single(sql: &str) {
    let f = Store::new();
    let (h, w) = f.open().await;
    single(&f, &h).await;
    close(h, w).await;
    execute(&f, sql);
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(f.path("out")).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn proof_offset_must_match_primary_key() {
    invalid_single("UPDATE units SET start=x'0000000000000001'").await;
}

#[tokio::test]
async fn failed_bitmap_reset_cannot_make_a_recreated_empty_file_look_complete() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    close(h, w).await;
    fs::remove_file(f.path("out")).unwrap();
    execute(
        &f,
        "CREATE TRIGGER fail_delete BEFORE DELETE ON units
         BEGIN SELECT RAISE(ABORT, 'database failure'); END;",
    );
    let (h, w) = f.open().await;
    assert!(!f.path("out").exists());
    assert_eq!(prepare(&h, id, 8).await, Err(Error::Storage));
    drop(h);
    w.await.unwrap();
    // 撤销断点失败后，不能让重建的空文件在下一次仅检查存在性时获得原授权。
    execute(&f, "DROP TRIGGER fail_delete");
    let (h, w) = f.open().await;
    prepare(&h, id, 8).await.unwrap();
    let t = h.snapshot(id).await.unwrap().task;
    assert_ne!(t.download, Download::Completed);
    assert_eq!((t.recoverable, t.shareable), (0, 0));
    assert!(h.units(id).await.unwrap().is_empty());
    assert_eq!(fs::metadata(f.path("out")).unwrap().len(), 0);
    close(h, w).await;
}

async fn checkpoint(h: &EngineHandle, file: PathBuf) -> TaskId {
    fs::write(&file, b"data").unwrap();
    let bt = create(
        h,
        Command::Add {
            key: TaskKey {
                protocol: Bt,
                fingerprint: "checkpoint".into(),
                destination: "unmanaged".into(),
            },
            size: 4,
            paused: false,
        },
    )
    .await;
    let d = h.download_ready(bt).await.unwrap();
    let unit = v1(0, b"data");
    h.checkpoint(
        &d,
        Checkpoint {
            path: file,
            range: unit.range,
            sha256: unit.sha256,
            evidence: unit.evidence,
        },
    )
    .await
    .unwrap();
    drop(d);
    bt
}

#[tokio::test]
async fn explicit_resume_requeues_only_the_unavailable_directory_without_restarting() {
    use download_kernel::controller::Target;
    let f = Store::new();
    let root = f.path("volume");
    let offline = f.path("offline");
    fs::create_dir(&root).unwrap();
    let (h, w) = f.open().await;
    let unmanaged = checkpoint(&h, root.join("checkpoint")).await;
    let managed = create(
        &h,
        add(
            Bt,
            "managed",
            Layout::Files(vec![f.selected("volume/out", 4, true)]),
        ),
    )
    .await;
    let lease = h.download_ready(managed).await.unwrap();
    write(&h, &lease, 0, b"data").await.unwrap();
    h.verify_unit(&lease, v1(0, b"data")).await.unwrap();
    h.complete(&lease).await.unwrap();
    drop(lease);
    close(h, w).await;

    fs::rename(&root, &offline).unwrap();
    let (h, w) = f.open().await;
    for id in [managed, unmanaged] {
        assert_eq!(prepare(&h, id, 4).await, Err(Error::Storage));
    }
    apply(&h, Command::Resume(Target::All)).await.unwrap();
    apply(&h, Command::Resume(Target::Protocol(Bt)))
        .await
        .unwrap();
    assert!(h.snapshot(managed).await.unwrap().recovery_blocked);
    // 目录仍不可达。显式继续只读数据库，调度时才会再次发现离线。
    apply(&h, Command::Resume(Target::Task(managed)))
        .await
        .unwrap();
    assert!(h.snapshot(unmanaged).await.unwrap().recovery_blocked);
    assert_eq!(prepare(&h, managed, 4).await, Err(Error::Storage));
    assert_eq!(
        h.upload_ready(managed, 0..4).await.err(),
        Some(Error::Storage)
    );
    assert!(!root.exists());
    fs::rename(&offline, &root).unwrap();
    for id in [managed, unmanaged] {
        apply(&h, Command::Pause(Target::Task(id))).await.unwrap();
        apply(&h, Command::Resume(Target::Task(id))).await.unwrap();
        prepare(&h, id, 4).await.unwrap();
        let view = h.snapshot(id).await.unwrap();
        assert!(!view.recovery_blocked);
        assert_eq!((view.task.recoverable, view.task.shareable), (4, 4));
        drop(h.upload_ready(id, 0..4).await.unwrap());
    }
    assert_eq!(
        h.snapshot(managed).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(
        h.snapshot(unmanaged).await.unwrap().task.download,
        Download::Queued
    );
    close(h, w).await;
}

#[tokio::test]
async fn offline_output_directory_preserves_units_and_checkpoints_until_it_returns() {
    let f = Store::new();
    let root = f.path("volume");
    let offline = f.path("offline");
    fs::create_dir(&root).unwrap();
    let (h, w) = f.open().await;
    let healthy = single(&f, &h).await;
    let bt = checkpoint(&h, root.join("unmanaged")).await;
    let managed = create(
        &h,
        add(
            Bt,
            "managed",
            Layout::Files(vec![f.selected("volume/out", 4, true)]),
        ),
    )
    .await;
    let d = h.download_ready(managed).await.unwrap();
    write(&h, &d, 0, b"data").await.unwrap();
    h.verify_unit(&d, v1(0, b"data")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;

    // 任务库所在卷仍可用。仅下载目录暂时消失，不能由一次启动永久清空已提交证据。
    fs::rename(&root, &offline).unwrap();
    let (h, w) = f.open().await;
    for id in [managed, bt] {
        assert_eq!(prepare(&h, id, 4).await, Err(Error::Storage));
        let view = h.snapshot(id).await.unwrap();
        assert!(view.recovery_blocked, "task {id:?}");
        assert_eq!(
            (
                view.task.verified,
                view.task.shareable,
                view.task.recoverable
            ),
            (0, 0, 0)
        );
        assert_eq!(h.upload_ready(id, 0..4).await.err(), Some(Error::Storage));
    }
    assert!(h.units(managed).await.unwrap().is_empty());
    assert!(h.checkpoints(bt).await.unwrap().is_empty());
    assert_eq!(h.snapshot(healthy).await.unwrap().task.recoverable, 8);
    close(h, w).await;

    fs::rename(&offline, &root).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.units(managed).await.unwrap(), vec![v1(0, b"data")]);
    assert_eq!(h.checkpoints(bt).await.unwrap().len(), 1);
    for id in [managed, bt] {
        prepare(&h, id, 4).await.unwrap();
        let view = h.snapshot(id).await.unwrap();
        assert!(!view.recovery_blocked);
        assert_eq!(view.task.recoverable, 4);
        drop(h.upload_ready(id, 0..4).await.unwrap());
    }
    close(h, w).await;

    // 卷仍在线、仅文件被删除时，原有内容授权必须失效。
    for name in ["out", "unmanaged"] {
        fs::remove_file(root.join(name)).unwrap();
    }
    let (h, w) = f.open().await;
    for id in [managed, bt] {
        prepare(&h, id, 4).await.unwrap();
        let view = h.snapshot(id).await.unwrap();
        assert!(!view.recovery_blocked);
        assert_eq!(view.task.recoverable, 0);
    }
    assert!(h.units(managed).await.unwrap().is_empty());
    assert!(h.checkpoints(bt).await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test]
async fn missing_managed_files_reopen_at_registered_paths_across_protocols() {
    let f = Store::new();
    fs::write(f.path("file.bin"), b"user").unwrap();
    let (mut h, mut w) = f.open().await;
    let http = create(&h, add(Http, "http", Layout::Stream(f.path("file.bin")))).await;
    let ed = create(
        &h,
        add(Ed2k, "ed", Layout::Files(vec![f.selected("ed", 4, true)])),
    )
    .await;
    let bt = create(
        &h,
        add(
            Bt,
            "aligned",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![f.selected("first", 4, true), f.selected("second", 4, true)],
            },
        ),
    )
    .await;
    for attempt in 0..2 {
        for id in [http, ed, bt] {
            let lease = h.download_ready(id).await.unwrap();
            write(&h, &lease, 0, b"data").await.unwrap();
            if id != http {
                let mut unit = v1(0, b"data");
                if id == ed {
                    unit.evidence = Evidence::Ed2k {
                        part: md4::Md4::digest(b"data").into(),
                    };
                }
                h.verify_unit(&lease, unit).await.unwrap();
            }
            if id == bt && attempt == 0 {
                write(&h, &lease, 4, b"keep").await.unwrap();
                h.verify_unit(&lease, v1(4, b"keep")).await.unwrap();
            }
            h.complete(&lease).await.unwrap();
        }
        if attempt == 1 {
            break;
        }
        close(h, w).await;
        for name in ["file（1）.bin", "ed", "first"] {
            assert_eq!(fs::read(f.path(name)).unwrap(), b"data");
            fs::remove_file(f.path(name)).unwrap();
        }
        (h, w) = f.open().await;
        // 只调度一个任务时，不得顺便恢复同一目录下另外两个任务。
        for (id, name, bytes) in [(http, "file（1）.bin", 4), (ed, "ed", 4), (bt, "first", 8)] {
            assert!(!f.path(name).exists());
            prepare(&h, id, bytes).await.unwrap();
            assert_eq!(fs::metadata(f.path(name)).unwrap().len(), 0);
        }
        for id in [http, ed, bt] {
            let view = h.snapshot(id).await.unwrap();
            assert!(!view.recovery_blocked);
            assert_ne!(view.task.download, Download::Completed);
            let kept = if id == bt { 4 } else { 0 };
            assert_eq!((view.task.recoverable, view.task.shareable), (kept, kept));
        }
        assert_eq!(h.units(bt).await.unwrap(), vec![v1(4, b"keep")]);
        assert!(h.units(ed).await.unwrap().is_empty());
    }
    close(h, w).await;
    let (h, w) = f.open().await;
    for id in [http, ed, bt] {
        assert_eq!(
            h.snapshot(id).await.unwrap().task.download,
            Download::Completed
        );
    }
    assert_eq!(fs::read(f.path("file.bin")).unwrap(), b"user");
    assert_eq!(fs::read(f.path("file（1）.bin")).unwrap(), b"data");
    assert_eq!(fs::read(f.path("second")).unwrap(), b"keep");
    assert!(!f.path("file（2）.bin").exists());
    close(h, w).await;
}

#[tokio::test]
async fn the_first_download_or_upload_lease_prepares_only_that_task_before_granting_access() {
    for request_upload in [false, true] {
        let f = Store::new();
        let (h, w) = f.open().await;
        let id = single(&f, &h).await;
        close(h, w).await;
        fs::remove_file(f.path("out")).unwrap();
        let (h, w) = f.open().await;
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        assert!(!f.path("out").exists());
        if request_upload {
            assert_eq!(
                h.upload_ready(id, 0..1).await.err(),
                Some(Error::NotVerified)
            );
        } else {
            drop(h.download_ready(id).await.unwrap());
        }
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
        assert_eq!(fs::metadata(f.path("out")).unwrap().len(), 0);
        close(h, w).await;
    }
}

#[tokio::test]
async fn queued_reads_and_writes_only_check_outputs_when_their_slot_opens() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let bt = single(&f, &h).await;
    let http = create(&h, add(Http, "http", Layout::Stream(f.path("http")))).await;
    close(h, w).await;
    for name in ["out", "http"] {
        fs::remove_file(f.path(name)).unwrap();
    }

    let (h, w) = f.open().await;
    let slots = |downloads, uploads| Command::SetSlots(Slots { downloads, uploads });
    apply(&h, slots(0, 0)).await.unwrap();
    let mut upload = Box::pin(h.upload_ready(bt, 0..1));
    let mut download = Box::pin(h.download_ready(http));
    pending::pending(upload.as_mut()).await;
    pending::pending(download.as_mut()).await;
    // 查询分片与排队请求走同一消息通道。两个方向均没有名额，不能预先清空位图或补建文件。
    assert_eq!(h.units(bt).await.unwrap(), vec![v1(0, b"abcdefgh")]);
    assert_eq!(h.snapshot(bt).await.unwrap().task.recoverable, 8);
    assert!(!f.path("out").exists());
    assert!(!f.path("http").exists());

    apply(&h, slots(1, 0)).await.unwrap();
    drop(download.await.unwrap());
    assert!(f.path("http").is_file());
    assert_eq!(h.snapshot(bt).await.unwrap().task.recoverable, 8);
    assert!(!f.path("out").exists());
    apply(&h, slots(1, 1)).await.unwrap();
    assert_eq!(upload.await.err(), Some(Error::NotVerified));
    assert_eq!(h.snapshot(bt).await.unwrap().task.recoverable, 0);
    assert!(f.path("out").is_file());
    close(h, w).await;
}

#[tokio::test]
async fn finalize_before_first_lease_rebinds_the_recovered_file_for_upload() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "rename",
            Layout::Files(vec![f.selected("tmp", 4, true)]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"data").await.unwrap();
    h.verify_unit(&d, v1(0, b"data")).await.unwrap();
    drop(d);
    close(h, w).await;

    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 4);
    apply(&h, Command::Finalize(id, f.path("dest")))
        .await
        .unwrap();
    drop(buffer(&h, id, 0..4).await);
    assert!(!f.path("tmp").exists());
    assert_eq!(fs::read(f.path("dest")).unwrap(), b"data");
    close(h, w).await;
}

#[tokio::test]
async fn shutdown_and_remove_without_scheduling_never_recreate_missing_files() {
    use download_kernel::controller::Target;

    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    apply(&h, Command::Pause(Target::Task(id))).await.unwrap();
    close(h, w).await;
    fs::remove_file(f.path("out")).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert!(!f.path("out").exists());
    close(h, w).await;
    assert!(!f.path("out").exists());
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    apply(&h, Command::Remove(id)).await.unwrap();
    assert!(!f.path("out").exists());
    close(h, w).await;
}

#[tokio::test]
async fn live_output_loss_cancels_prefetch_and_preserves_independent_units() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "separate",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![f.selected("first", 4, true), f.selected("second", 4, true)],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(0, b"lost"), (4, b"keep")] {
        write(&h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    let mut pending = buffer(&h, id, 0..4).await;
    fs::remove_file(f.path("first")).unwrap();
    assert!(pending.send(|_| panic!("stale data")).await.is_err());
    drop(pending);
    assert_eq!(fs::metadata(f.path("first")).unwrap().len(), 0);
    assert_eq!(h.units(id).await.unwrap(), vec![v1(4, b"keep")]);
    let t = h.snapshot(id).await.unwrap().task;
    assert_eq!((t.recoverable, t.shareable), (4, 4));
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn stream_and_checkpoint_progress_does_not_require_reading_the_body() {
    use download_kernel::controller::Target;
    use std::os::unix::fs::PermissionsExt;

    let f = Store::new();
    let (h, w) = f.open().await;
    let stream = create(&h, add(Http, "stream", Layout::Stream(f.path("out")))).await;
    let d = h.download_ready(stream).await.unwrap();
    write(&h, &d, 0, b"abcd").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    let file = f.path("unmanaged");
    let bt = checkpoint(&h, file.clone()).await;
    close(h, w).await;
    let paths = [f.path("out"), file];
    for path in &paths {
        fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
    }
    if fs::File::open(&paths[0]).is_ok() {
        // 特权账户不受普通权限位限制。
        return;
    }
    let (h, w) = f.open().await;
    for id in [stream, bt] {
        prepare(&h, id, 4).await.unwrap();
        let view = h.snapshot(id).await.unwrap();
        assert!(!view.recovery_blocked);
        assert_eq!(view.task.selected_size, Some(4));
        assert_eq!(view.task.recoverable, 4);
    }
    assert_eq!(
        h.snapshot(stream).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(h.checkpoints(bt).await.unwrap().len(), 1);
    // 会话暂停会持久化所有任务。不能丢弃暂时不可读取的文件的检查点。
    apply(&h, Command::Pause(Target::All)).await.unwrap();
    apply(&h, Command::Resume(Target::All)).await.unwrap();
    close(h, w).await;

    for path in &paths {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let (h, w) = f.open().await;
    let view = h.snapshot(stream).await.unwrap();
    assert!(!view.recovery_blocked);
    assert_eq!(view.task.download, Download::Completed);
    assert_eq!(view.task.recoverable, 4);
    assert_eq!(h.checkpoints(bt).await.unwrap().len(), 1);
    drop(h.upload_ready(bt, 0..4).await.unwrap());
    close(h, w).await;
}

#[tokio::test]
async fn file_index_cannot_redirect_completed_task() {
    invalid_single("UPDATE files SET path=path || '.redirect'").await;
}

#[tokio::test]
async fn extra_claim_cannot_expand_a_purge_to_an_unlisted_file() {
    let f = Store::new();
    let (h, w) = f.open().await;
    pair(&f, &h).await;
    close(h, w).await;
    execute(
        &f,
        "INSERT INTO layout_claims(task,path)
                SELECT task,path || '.extra' FROM layout_claims LIMIT 1",
    );
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(f.path("left")).unwrap(), b"abcd");
    assert_eq!(fs::read(f.path("right")).unwrap(), b"efgh");
}

#[tokio::test]
async fn missing_piece_record_downgrades_completion_even_when_file_length_matches() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    close(h, w).await;
    execute(&f, "DELETE FROM units");
    let (h, w) = f.open().await;
    let state = h.snapshot(id).await.unwrap().task;
    assert_ne!(state.download, Download::Completed);
    assert_eq!(
        (state.verified, state.shareable, state.recoverable),
        (0, 0, 0)
    );
    assert_eq!(
        h.upload_ready(id, 0..8).await.err(),
        Some(Error::NotVerified)
    );
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcdefgh").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcdefgh")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn existing_http_stream_keeps_eof_until_the_registered_file_disappears() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(&h, add(Http, "stream", Layout::Stream(f.path("out")))).await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcd").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    // 包括截短到零及变长。恢复只复用已提交的长度，不能按实际长度改写进度或文件。
    for data in [b"abXd".as_slice(), b"", b"abcdef"] {
        write_with_changed_mtime(&f.path("out"), data);
        let (h, w) = f.open().await;
        prepare(&h, id, 4).await.unwrap();
        let state = h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (state.selected_size, state.recoverable, state.written),
            (Some(4), 4, 4)
        );
        assert_eq!(state.download, Download::Completed);
        close(h, w).await;
        assert_eq!(fs::read(f.path("out")).unwrap(), data);
    }
    fs::remove_file(f.path("out")).unwrap();
    let (h, w) = f.open().await;
    assert!(!f.path("out").exists());
    prepare(&h, id, 4).await.unwrap();
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!((state.selected_size, state.recoverable), (None, 0));
    assert_ne!(state.download, Download::Completed);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"xy").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(fs::read(f.path("out")).unwrap(), b"xy");
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 2);
    close(h, w).await;
}

#[tokio::test]
async fn same_length_replacement_is_detected_on_first_upload_of_the_affected_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(Bt, "parts", Layout::Files(vec![f.selected("out", 8, true)])),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcdefgh").await.unwrap();
    for (start, data) in [(0, b"abcd"), (4, b"efgh")] {
        h.verify_unit(&d, v1(start, data)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    fs::rename(f.path("out"), f.path("original")).unwrap();
    write_with_changed_mtime(&f.path("out"), b"abcdXfgh");
    let (h, w) = f.open().await;
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!(state.download, Download::Completed);
    assert_eq!((state.verified, state.recoverable), (8, 8));
    drop(buffer(&h, id, 1..3).await);
    assert_eq!(h.units(id).await.unwrap().len(), 2);
    // 请求的 fgh 没有变化，仍须发现同片开头的 X，不允许部分泄露。
    reject_stale_upload(&h, id, 5..8).await;
    assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"abcd")]);
    close(h, w).await;
    for _ in 0..2 {
        let (h, w) = f.open().await;
        let state = h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (state.verified, state.shareable, state.recoverable),
            (4, 4, 4)
        );
        assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"abcd")]);
        drop(h.upload_ready(id, 0..4).await.unwrap());
        assert_eq!(
            h.upload_ready(id, 4..8).await.err(),
            Some(Error::NotVerified)
        );
        close(h, w).await;
    }
    assert_eq!(fs::read(f.path("original")).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn first_ed2k_upload_checks_every_recovered_part_in_the_requested_range() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(Ed2k, "ed", Layout::Files(vec![f.selected("out", 8, true)])),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(0, b"abcd"), (4, b"efgh")] {
        write(&h, &d, start, bytes).await.unwrap();
        let mut unit = v1(start, bytes);
        unit.evidence = Evidence::Ed2k {
            part: md4::Md4::digest(bytes).into(),
        };
        h.verify_unit(&d, unit).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;

    write_with_changed_mtime(&f.path("out"), b"abcdefgX");
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    // 窗口横跨两个单元，损坏的是第二个单元中未被请求的字节。
    reject_stale_upload(&h, id, 2..6).await;
    let units = h.units(id).await.unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].range, 0..4);
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 4);
    drop(buffer(&h, id, 1..4).await);
    close(h, w).await;
}

#[tokio::test]
async fn resume_does_not_touch_missing_files_until_the_task_is_scheduled_again() {
    use download_kernel::controller::Target;

    for scope in 0..3 {
        let f = Store::new();
        let (h, w) = f.open().await;
        let id = single(&f, &h).await;
        let mut gates = [Target::Task(id), Target::Protocol(Bt), Target::All];
        gates.rotate_right(scope);
        for gate in gates {
            apply(&h, Command::Pause(gate)).await.unwrap();
        }
        fs::remove_file(f.path("out")).unwrap();
        for (index, gate) in gates.into_iter().enumerate() {
            apply(&h, Command::Resume(gate)).await.unwrap();
            if index + 1 < gates.len() {
                assert_eq!(h.management().prepare_task(id).await, Err(Error::Paused));
            }
            assert!(!f.path("out").exists());
            assert_eq!(h.units(id).await.unwrap().len(), 1);
        }
        prepare(&h, id, 8).await.unwrap();
        let state = h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (state.recoverable, state.written, state.shareable),
            (0, 0, 0)
        );
        assert_ne!(state.download, Download::Completed);
        assert!(h.units(id).await.unwrap().is_empty());
        assert_eq!(fs::metadata(f.path("out")).unwrap().len(), 0);
        close(h, w).await;
    }
}

#[tokio::test]
async fn repeated_pause_resume_keeps_existing_output_progress_but_rechecks_before_upload() {
    use download_kernel::controller::Target;

    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    // 在同一会话内这片曾被读取。暂停前的信任状态不得跨越文件被更换的窗口。
    drop(buffer(&h, id, 0..1).await);
    for target in [Target::Task(id), Target::Protocol(Bt), Target::All] {
        apply(&h, Command::Pause(target)).await.unwrap();
        write_with_changed_mtime(&f.path("out"), b"ab");
        apply(&h, Command::Resume(target)).await.unwrap();
        prepare(&h, id, 8).await.unwrap();
        let t = h.snapshot(id).await.unwrap().task;
        assert_eq!((t.download, t.recoverable), (Download::Completed, 8));
        assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"abcdefgh")]);
    }
    reject_stale_upload(&h, id, 0..1).await;
    assert!(h.units(id).await.unwrap().is_empty());
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 0);
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn replaced_symlink_is_neither_restored_nor_recreated_as_an_ordinary_file() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = single(&f, &h).await;
    close(h, w).await;
    let out = f.path("out");
    let original = f.path("original");
    fs::rename(&out, &original).unwrap();
    std::os::unix::fs::symlink(&original, &out).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(prepare(&h, id, 8).await, Err(Error::Storage));
    let t = h.snapshot(id).await.unwrap();
    assert!(t.recovery_blocked);
    assert_eq!((t.task.recoverable, t.task.shareable), (0, 0));
    assert_eq!(
        apply(
            &h,
            Command::Resume(download_kernel::controller::Target::Task(id))
        )
        .await,
        Err(Error::Storage)
    );
    assert!(out.is_symlink());
    close(h, w).await;
    fs::remove_file(&out).unwrap();
    fs::rename(&original, &out).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(fs::read(&out).unwrap(), b"abcdefgh");
    close(h, w).await;
}
