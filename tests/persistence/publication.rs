//! 在落库的发布意图和文件系统操作之间模拟退出。只在控制器完全退出后改变现场。
use super::*;

async fn prepared(ranges: &[Range<u64>]) -> (Fixture, TaskId) {
    let f = Fixture::new();
    let (h, w) = f.open().await;
    let id = f.create(&h, Protocol::Bt).await;
    let d = h.download_ready(id).await.unwrap();
    for range in ranges {
        h.checkpoint(&d, f.block(range.clone())).await.unwrap();
    }
    drop(d);
    shutdown(h, w).await;
    (f, id)
}

fn intent(f: &Fixture, path: &Path) {
    let db = Connection::open(&f.db).unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO pending_fs(task,destination) SELECT id,?1 FROM tasks",
            [path.to_str().unwrap()]
        )
        .unwrap(),
        1
    );
}

fn pending(f: &Fixture) -> i64 {
    Connection::open(&f.db)
        .unwrap()
        .query_row("SELECT count(*) FROM pending_fs", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn resume_between_intent_and_link_moves_the_file_exactly_once() {
    let (f, id) = prepared(&[0..4, 4..8]).await;
    intent(&f, &f.dest);
    for first in [true, false] {
        let (h, w) = f.open().await;
        if first {
            assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
            assert!(!f.dest.exists());
            assert_eq!(
                h.checkpoints(id).await.unwrap(),
                vec![f.block(0..4), f.block(4..8)]
            );
        }
        h.management().prepare_task(id).await.unwrap();
        assert!(!f.file.exists());
        assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
        let checkpoints = h.checkpoints(id).await.unwrap();
        assert_eq!(checkpoints.len(), 2);
        assert!(checkpoints.iter().all(|b| b.path == f.dest));
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        shutdown(h, w).await;
        assert_eq!(pending(&f), 0);
    }
}

#[tokio::test]
async fn resume_with_two_names_keeps_a_verified_destination_link_or_copy() {
    for independent_copy in [false, true] {
        let (f, id) = prepared(&[0..4, 4..8]).await;
        intent(&f, &f.dest);
        if independent_copy {
            fs::write(&f.dest, b"abcdefgh").unwrap();
        } else {
            fs::hard_link(&f.file, &f.dest).unwrap();
        }
        let (h, w) = f.open().await;
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
        h.management().prepare_task(id).await.unwrap();
        assert!(!f.file.exists());
        assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
        shutdown(h, w).await;
        assert_eq!(pending(&f), 0);
    }
}

#[tokio::test]
async fn late_destination_conflict_preserves_both_files_and_allows_retry_elsewhere() {
    let (f, id) = prepared(&[0..4, 4..8]).await;
    intent(&f, &f.dest);
    fs::write(&f.dest, b"abcdXXXX").unwrap();
    let (h, w) = f.open().await;
    h.management().prepare_task(id).await.unwrap();
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdXXXX");
    let other = f.dest.with_file_name("different.bin");
    apply(&h, Command::Finalize(id, other.clone())).await;
    shutdown(h, w).await;
    assert_eq!(pending(&f), 0);
    assert_eq!(fs::read(other).unwrap(), b"abcdefgh");
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdXXXX");
}

#[tokio::test]
async fn recovery_never_removes_a_source_when_another_task_owns_the_target() {
    let (f, _) = prepared(&[0..4, 4..8]).await;
    let (h, worker) = f.open().await;
    f.create(&h, Protocol::Ed2k).await;
    shutdown(h, worker).await;
    fs::write(&f.dest, b"abcdefgh").unwrap();
    {
        let db = Connection::open(&f.db).unwrap();
        db.execute(
            "INSERT INTO pending_fs SELECT task,?1 FROM files",
            [f.dest.to_str().unwrap()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO layout_claims(task,path) SELECT id,?1 FROM tasks WHERE id NOT IN (SELECT task FROM files)",
            [f.dest.to_str().unwrap()],
        ).unwrap();
    }
    assert_eq!(
        EngineHandle::open(config(), &f.db).await.err(),
        Some(Error::Conflict)
    );
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
    assert_eq!(pending(&f), 1);
}

#[tokio::test]
async fn relative_publication_intent_cannot_resolve_against_process_directory() {
    let (f, _) = prepared(&[0..4, 4..8]).await;
    intent(&f, Path::new("unexpected.bin"));
    assert_eq!(
        EngineHandle::open(config(), &f.db).await.err(),
        Some(Error::InvalidStore)
    );
    assert_eq!(pending(&f), 1);
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn recovery_refuses_to_publish_a_gap_or_missing_tail_even_when_length_matches() {
    for (left, right) in [(0..3, 4..8), (0..3, 3..7)] {
        let (f, id) = prepared(&[left, right]).await;
        intent(&f, &f.dest);
        let (h, w) = f.open().await;
        assert_eq!(
            h.management().prepare_task(id).await,
            Err(Error::NotVerified)
        );
        shutdown(h, w).await;
        assert_eq!(pending(&f), 1);
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
        assert!(!f.dest.exists());
    }
}

#[tokio::test]
async fn missing_source_accepts_the_destination_after_verifying_its_contents() {
    let (f, id) = prepared(&[0..4, 4..8]).await;
    intent(&f, &f.dest);
    fs::remove_file(&f.file).unwrap();
    fs::write(&f.dest, b"abcdefgh").unwrap();
    let (h, worker) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(
        h.checkpoints(id).await.unwrap(),
        vec![f.block(0..4), f.block(4..8)]
    );
    h.management().prepare_task(id).await.unwrap();
    let blocks = h.checkpoints(id).await.unwrap();
    assert_eq!(blocks.len(), 2);
    assert!(blocks.iter().all(|b| b.path == f.dest));
    shutdown(h, worker).await;
    assert_eq!(pending(&f), 0);
}

#[tokio::test]
async fn missing_source_and_corrupt_destination_do_not_transfer_ownership() {
    let (f, id) = prepared(&[0..4, 4..8]).await;
    intent(&f, &f.dest);
    let original = f.file.with_file_name("relocated.part");
    fs::rename(&f.file, &original).unwrap();
    fs::write(&f.dest, b"abcdXXXX").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(
        h.management().prepare_task(id).await,
        Err(Error::FileChanged)
    );
    shutdown(h, w).await;
    assert_eq!(pending(&f), 1);
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdXXXX");
    assert_eq!(fs::read(original).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn corrupt_checkpoint_lengths_cannot_overlap_or_exceed_task_size() {
    for sql in [
        "UPDATE checkpoints SET stop=x'0000000000000005' WHERE start=zeroblob(8)",
        "UPDATE checkpoints SET stop=x'0000000000000009' WHERE start<>zeroblob(8)",
    ] {
        let (f, _) = prepared(&[0..4, 4..8]).await;
        assert_eq!(
            Connection::open(&f.db).unwrap().execute(sql, []).unwrap(),
            1
        );
        assert_eq!(
            EngineHandle::open(config(), &f.db).await.err(),
            Some(Error::InvalidStore)
        );
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    }
}

#[tokio::test]
async fn completed_file_without_an_ownership_record_is_not_a_seed() {
    let (f, id) = prepared(&[0..4, 4..8]).await;
    let (h, w) = f.open().await;
    let d = h.download_ready(id).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    shutdown(h, w).await;
    Connection::open(&f.db)
        .unwrap()
        .execute_batch("PRAGMA foreign_keys=ON; DELETE FROM files")
        .unwrap();
    assert_eq!(
        EngineHandle::open(config(), &f.db).await.err(),
        Some(Error::InvalidStore)
    );
    assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
}
