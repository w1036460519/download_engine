//! 故障只注入已经关库的临时目录。恢复时核对进度、分享许可和用户文件。
use super::*;

fn execute(f: &Store, sql: &str) {
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .execute_batch(sql)
        .unwrap();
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
async fn sqlite_error_during_recheck_still_fails_store_startup() {
    let f = Store::new();
    let (h, w) = f.open().await;
    single(&f, &h).await;
    close(h, w).await;
    fs::write(f.path("out"), b"ABCDEFGH").unwrap();
    execute(
        &f,
        "CREATE TRIGGER fail_delete BEFORE DELETE ON units
         BEGIN SELECT RAISE(ABORT, 'database failure'); END;",
    );
    assert_eq!(f.try_open().await.err(), Some(Error::Storage));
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
        let view = h.snapshot(id).await.unwrap();
        assert!(!view.recovery_blocked);
        assert_eq!(view.task.recoverable, 0);
    }
    assert!(h.units(managed).await.unwrap().is_empty());
    assert!(h.checkpoints(bt).await.unwrap().is_empty());
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_stream_and_checkpoint_keep_evidence_across_management_changes() {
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
        let view = h.snapshot(id).await.unwrap();
        assert!(view.recovery_blocked);
        assert_eq!(view.task.selected_size, Some(4));
        assert_eq!(view.task.recoverable, 0);
        assert_eq!(h.download_ready(id).await.err(), Some(Error::Storage));
    }
    assert!(h.checkpoints(bt).await.unwrap().is_empty());
    assert_eq!(h.upload_ready(bt, 0..4).await.err(), Some(Error::Storage));
    // 会话暂停会持久化所有任务。不能把未完成复核的流改写成丢失 EOF 的状态。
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
        "INSERT INTO layout_claims(task,path,identity)
                SELECT task,path || '.extra',x'01' FROM layout_claims LIMIT 1",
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
async fn changed_http_stream_loses_eof_evidence_and_can_be_replaced_by_a_shorter_stream() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(&h, add(Http, "stream", Layout::Stream(f.path("out")))).await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcd").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    fs::write(f.path("out"), b"abXd").unwrap();
    let (h, w) = f.open().await;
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
async fn same_length_damage_withdraws_only_affected_piece_across_two_restarts() {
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
    fs::write(f.path("out"), b"abcdXfgh").unwrap();
    for _ in 0..2 {
        let (h, w) = f.open().await;
        let state = h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (state.verified, state.shareable, state.recoverable),
            (4, 4, 4)
        );
        assert_eq!(h.units(id).await.unwrap().len(), 1);
        drop(h.upload_ready(id, 0..4).await.unwrap());
        assert_eq!(
            h.upload_ready(id, 4..8).await.err(),
            Some(Error::NotVerified)
        );
        close(h, w).await;
    }
}
