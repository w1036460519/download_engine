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
