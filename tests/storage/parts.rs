//! 用真实文件和原始逻辑偏移验证整片存储，不复用被测的记录解析逻辑。
use super::*;

#[path = "parts/lifecycle.rs"]
mod lifecycle;

// 本文件的每个用例只创建一个跨文件任务，内部目录不能出现在任何输出目录中。
fn parts_dir(f: &Store) -> PathBuf {
    let mut paths = fs::read_dir(f.path(".parts")).unwrap();
    let dir = paths.next().unwrap().unwrap().path();
    assert!(dir.is_dir() && paths.next().is_none());
    dir
}

fn piece(f: &Store, index: u32) -> PathBuf {
    parts_dir(f).join(index.to_string())
}

fn check_parts(f: &Store) {
    assert_eq!(fs::read(piece(f, 0)).unwrap(), b"XYab");
    assert_eq!(fs::read(piece(f, 2)).unwrap(), b"ghUV");
    assert_eq!(fs::read_dir(parts_dir(f)).unwrap().count(), 2);
}

async fn progress(h: &EngineHandle, id: TaskId) -> Vec<Option<u64>> {
    let layout = h.management().bt_outputs(id).await.unwrap();
    assert_eq!(layout.outputs.len(), layout.verified_bytes.len());
    assert_eq!(
        layout.verified_bytes.iter().flatten().sum::<u64>(),
        h.snapshot(id).await.unwrap().task.verified
    );
    layout.verified_bytes
}

#[tokio::test]
async fn file_progress_uses_only_verified_slices_and_replays_them_on_restart() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(&h, add(Bt, "progress", layout(&f, true))).await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 8, b"ghUV").await.unwrap();
    write(&h, &d, 4, b"cdef").await.unwrap();
    assert_eq!(progress(&h, id).await, [Some(0), Some(0), Some(0)]);
    h.verify_unit(&d, v1(8, b"ghUV")).await.unwrap();
    assert_eq!(progress(&h, id).await, [Some(0), Some(2), Some(2)]);
    h.verify_unit(&d, v1(4, b"cdef")).await.unwrap();
    assert_eq!(progress(&h, id).await, [Some(0), Some(6), Some(2)]);
    drop(d);
    close(h, w).await;

    let (h, w) = f.open().await;
    assert_eq!(progress(&h, id).await, [Some(0), Some(6), Some(2)]);
    close(h, w).await;
}

async fn registered_tree(f: &Store, h: &EngineHandle) -> (TaskId, PathBuf) {
    fs::create_dir_all(f.path("downloads/root/nested")).unwrap();
    let root = f.path("downloads/root").canonicalize().unwrap();
    let id = create(
        h,
        add(
            Bt,
            "tree",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![
                    f.selected("downloads/root/a", 2, true),
                    f.selected("downloads/root/nested/b", 2, true),
                    f.selected("downloads/root/nested/c", 4, true),
                ],
            },
        ),
    )
    .await;
    h.management()
        .register_bt_directories(id, vec![root.clone(), root.join("nested")])
        .await
        .unwrap();
    let d = h.download_ready(id).await.unwrap();
    write(h, &d, 0, b"XYab").await.unwrap();
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    assert!(!root.join(".parts").exists());
    (id, root)
}

#[tokio::test]
async fn purge_removes_registered_tree_with_retained_files_and_parts_after_restart() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let (id, root) = registered_tree(&f, &h).await;
    let parts = parts_dir(&f);
    apply(
        &h,
        Command::SelectBt {
            task: id,
            expected: None,
            outputs: vec![Some(root.join("a")), None, None],
        },
    )
    .await
    .unwrap();
    assert!(parts.join("0").is_file() && root.join("nested/b").is_file());
    close(h, w).await;
    let (h, w) = f.open().await;
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(!root.exists() && !parts.exists());
    assert!(f.path("downloads").is_dir());
    close(h, w).await;
}

#[tokio::test]
async fn purge_keeps_foreign_entries_in_the_tree_and_other_tasks_in_the_same_parent() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let (id, root) = registered_tree(&f, &h).await;
    let parts = parts_dir(&f);
    let other = create(
        &h,
        add(Http, "other", Layout::Stream(f.path("downloads/other"))),
    )
    .await;
    fs::write(root.join("keep"), b"user").unwrap();
    fs::create_dir(root.join("empty")).unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert_eq!(fs::read(root.join("keep")).unwrap(), b"user");
    assert!(root.join("empty").is_dir());
    assert!(!root.join("nested").exists());
    assert!(!root.join("a").exists() && !parts.exists());
    assert_eq!(h.task_ids().await.unwrap(), vec![other]);
    assert!(f.path("downloads/other").is_file());
    apply(&h, Command::Purge(other)).await.unwrap();
    assert!(!f.path("downloads/other").exists());
    assert!(f.path("downloads").is_dir());
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn purge_never_walks_through_a_replaced_directory_in_a_registered_tree() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let (id, root) = registered_tree(&f, &h).await;
    let parts = parts_dir(&f);
    fs::rename(root.join("nested"), f.path("moved")).unwrap();
    fs::write(f.path("moved/b"), b"keep").unwrap();
    std::os::unix::fs::symlink(f.path("moved"), root.join("nested")).unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(root.join("nested").is_symlink());
    assert_eq!(fs::read(f.path("moved/b")).unwrap(), b"keep");
    assert!(f.path("moved/c").is_file());
    assert!(!root.join("a").exists() && !parts.exists());
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
}

fn layout(f: &Store, all: bool) -> Layout {
    Layout::Torrent {
        piece_length: 4,
        entries: vec![
            if all {
                f.selected("a", 2, true)
            } else {
                Entry::Skip(2)
            },
            f.selected("b", 8, true),
            if all {
                f.selected("c", 6, true)
            } else {
                Entry::Skip(6)
            },
        ],
    }
}

async fn download(f: &Store, h: &EngineHandle, all: bool) -> TaskId {
    let id = create(h, add(Bt, "cross", layout(f, all))).await;
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(8, b"ghUV"), (4, b"cdef"), (0, b"XYab"), (12, b"WXYZ")] {
        if start == 12 && !all {
            break;
        }
        write(h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    check_parts(f);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    assert_eq!(f.path("a").exists(), all);
    assert_eq!(f.path("c").exists(), all);
    let snapshot = h.snapshot(id).await.unwrap().task;
    assert_eq!(snapshot.written, if all { 16 } else { 8 });
    assert_eq!(snapshot.shareable, if all { 16 } else { 4 });
    id
}

#[tokio::test]
async fn full_selection_survives_restart_and_remove_keeps_only_outputs() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let parts = parts_dir(&f);
    close(h, w).await;
    // 已存在的实际输出不得在启动时从 .parts 重新投影，分享跨界片仍使用整片记录。
    write_with_changed_mtime(&f.path("b"), b"xxcdefyy");
    let (h, w) = f.open().await;
    prepare(&h, id, 16).await.unwrap();
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"xxcdefyy");
    assert_eq!(fs::read(f.path("c")).unwrap(), b"UVWXYZ");
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
    let mut r = buffer(&h, id, 1..3).await;
    r.send(|data| {
        assert_eq!(data, b"Ya");
        Ok(2)
    })
    .await
    .unwrap();
    drop(r);
    apply(&h, Command::Remove(id)).await.unwrap();
    assert!(!parts.exists());
    assert_eq!(fs::read(f.path("b")).unwrap(), b"xxcdefyy");
    close(h, w).await;
}

#[tokio::test]
async fn private_pieces_follow_the_database_after_moving_the_application() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let original = parts_dir(&f);
    close(h, w).await;

    // 用户输出仍在原来的下载目录。应用私有数据库和整片目录一起迁移。
    let moved = Store::new();
    for path in ["tasks.db", ".parts"] {
        fs::rename(f.path(path), moved.path(path)).unwrap();
    }
    fs::create_dir_all(&original).unwrap();
    fs::write(original.join("0"), b"keep").unwrap();
    fs::remove_file(f.path("a")).unwrap();
    fs::write(f.path("b"), b"xxcdefgh").unwrap();
    let (h, w) = moved.open().await;
    prepare(&h, id, 16).await.unwrap();
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"xxcdefgh");
    let current = parts_dir(&moved);
    apply(&h, Command::Remove(id)).await.unwrap();
    assert!(!current.exists());
    assert_eq!(fs::read(original.join("0")).unwrap(), b"keep");
    close(h, w).await;
}

#[tokio::test]
async fn cannot_claim_another_private_directory_by_editing_manifest() {
    let f = Store::new();
    let (h, w) = f.open().await;
    download(&f, &h, true).await;
    close(h, w).await;
    let db = rusqlite::Connection::open(f.path("tasks.db")).unwrap();
    db.execute(
        "UPDATE tasks SET state=CAST(json_set(CAST(state AS TEXT),'$.manifest.parts_dir','1-2') AS BLOB)",
        [],
    )
    .unwrap();
    drop(db);
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    check_parts(&f);
}

#[cfg(unix)]
#[tokio::test]
async fn purge_rejects_a_redirected_private_directory_before_touching_outputs() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let dir = parts_dir(&f);
    let other = f.path("other");
    fs::rename(&dir, &other).unwrap();
    std::os::unix::fs::symlink(&other, &dir).unwrap();
    assert_eq!(apply(&h, Command::Purge(id)).await, Err(Error::FileChanged));
    assert_eq!(fs::read(other.join("0")).unwrap(), b"XYab");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    fs::remove_file(&dir).unwrap();
    fs::rename(other, &dir).unwrap();
    apply(&h, Command::Remove(id)).await.unwrap();
    assert!(!dir.exists());
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn reopening_a_private_piece_rejects_a_new_hard_link() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(&h, add(Bt, "cross", layout(&f, true))).await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"XY").await.unwrap();
    drop(d);
    // 最后一份下载凭证归还后，下一次写入要重新打开整片文件并检查路径安全。
    fs::hard_link(piece(&f, 0), f.path("other")).unwrap();
    let d = h.download_ready(id).await.unwrap();
    assert_eq!(write(&h, &d, 2, b"ab").await, Err(Error::FileChanged));
    assert_eq!(fs::read(f.path("other")).unwrap(), b"XY");
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn missing_output_recovers_crossings_locally_and_revokes_only_the_inner_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    fs::remove_file(f.path("b")).unwrap();
    let (h, w) = f.open().await;
    assert!(!f.path("b").exists());
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    prepare(&h, id, 16).await.unwrap();
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!((s.recoverable, s.shareable, s.written), (12, 12, 12));
    assert_eq!(progress(&h, id).await, [Some(2), Some(4), Some(6)]);
    assert_ne!(s.download, Download::Completed);
    let expected = vec![v1(0, b"XYab"), v1(8, b"ghUV"), v1(12, b"WXYZ")];
    assert_eq!(h.units(id).await.unwrap(), expected);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"ab\0\0\0\0gh");
    check_parts(&f);
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.path("c")).unwrap(), b"UVWXYZ");
    close(h, w).await;

    let (h, w) = f.open().await;
    assert_eq!(h.units(id).await.unwrap(), expected);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 4, b"cdef").await.unwrap();
    h.verify_unit(&d, v1(4, b"cdef")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    check_parts(&f);
    close(h, w).await;
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_parts_directory_blocks_only_its_task_and_retries_on_restart() {
    use download_kernel::controller::Target;
    use std::os::unix::fs::PermissionsExt;

    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    let healthy = create(&h, add(Http, "healthy", Layout::Stream(f.path("healthy")))).await;
    close(h, w).await;

    // 无法读取整片目录有别于确认丢失。权限恢复后仍应能取回所有已提交的片。
    let parts = parts_dir(&f);
    let original = parts.metadata().unwrap().permissions();
    fs::set_permissions(&parts, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::metadata(parts.join("0")).is_ok() {
        // 特权进程可能绕过文件权限，无法通过权限位注入此故障。
        fs::set_permissions(&parts, original).unwrap();
        return;
    }
    let (h, w) = f.open().await;
    assert_eq!(prepare(&h, id, 8).await, Err(Error::Storage));
    let view = h.snapshot(id).await.unwrap();
    assert!(view.recovery_blocked);
    assert!(!view.task.paused);
    assert_eq!(view.task.download, Download::Paused);
    assert_eq!(view.task.share, Share::Paused);
    assert_eq!(view.task.selected_size, Some(8));
    assert_eq!((view.task.verified, view.task.written), (0, 0));
    assert_eq!((view.task.recoverable, view.task.shareable), (0, 0));
    assert!(h.units(id).await.unwrap().is_empty());
    assert_eq!(h.download_ready(id).await.err(), Some(Error::Storage));
    assert_eq!(h.upload_ready(id, 4..8).await.err(), Some(Error::Storage));
    assert_eq!(
        apply(&h, Command::Resume(Target::Task(id))).await,
        Err(Error::Storage)
    );
    apply(&h, Command::Priority(id, 42)).await.unwrap();
    assert!(!h.snapshot(healthy).await.unwrap().recovery_blocked);
    let d = h.download_ready(healthy).await.unwrap();
    write(&h, &d, 0, b"OK").await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;

    fs::set_permissions(&parts, original).unwrap();
    check_parts(&f);
    let (h, w) = f.open().await;
    prepare(&h, id, 8).await.unwrap();
    let view = h.snapshot(id).await.unwrap();
    assert!(!view.recovery_blocked);
    assert_eq!(view.priority, 42);
    assert_eq!(view.task.download, Download::Completed);
    assert_eq!((view.task.recoverable, view.task.shareable), (8, 4));
    assert_eq!(h.units(id).await.unwrap().len(), 3);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    assert_eq!(fs::read(f.path("healthy")).unwrap(), b"OK");
    close(h, w).await;
}

#[tokio::test]
async fn unavailable_output_directory_allows_removal_without_touching_user_files() {
    let f = Store::new();
    let (h, w) = f.open().await;
    fs::create_dir(f.path("outputs")).unwrap();
    let id = create(
        &h,
        add(
            Bt,
            "offline",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![Entry::Skip(2), f.selected("outputs/b", 2, true)],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"XYab").await.unwrap();
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    fs::rename(f.path("outputs"), f.path("offline")).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(prepare(&h, id, 2).await, Err(Error::Storage));
    assert!(h.snapshot(id).await.unwrap().recovery_blocked);
    assert_eq!(h.download_ready(id).await.err(), Some(Error::Storage));
    // 输出目录离线不影响清理内部整片。
    let parts = parts_dir(&f);
    apply(&h, Command::Remove(id)).await.unwrap();
    fs::rename(f.path("offline"), f.path("outputs")).unwrap();
    assert_eq!(fs::read(f.path("outputs/b")).unwrap(), b"ab");
    assert!(!parts.exists());
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test]
async fn missing_parts_never_reassembled_even_with_all_outputs_present() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    let parts = parts_dir(&f);
    fs::remove_dir_all(&parts).unwrap();
    let (h, w) = f.open().await;
    assert!(!parts.exists());
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    prepare(&h, id, 16).await.unwrap();
    assert!(!parts.exists());
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(12, b"WXYZ")]
    );
    let s = h.snapshot(id).await.unwrap().task;
    assert_ne!(s.download, Download::Completed);
    assert_eq!((s.recoverable, s.shareable), (8, 8));
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(!parts.exists());
    assert!(!f.path("b").exists());
    close(h, w).await;
}

#[tokio::test]
async fn existing_private_pieces_keep_their_committed_bits_regardless_of_length() {
    for damaged in [&b""[..], b"ghU", b"ghUVtail"] {
        let f = Store::new();
        let (h, w) = f.open().await;
        let id = download(&f, &h, false).await;
        close(h, w).await;
        fs::write(piece(&f, 2), damaged).unwrap();
        let (h, w) = f.open().await;
        prepare(&h, id, 8).await.unwrap();
        assert_eq!(
            h.units(id).await.unwrap(),
            vec![v1(0, b"XYab"), v1(4, b"cdef"), v1(8, b"ghUV")]
        );
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        assert_eq!(h.download_ready(id).await.err(), Some(Error::Completed));
        assert_eq!(fs::read(piece(&f, 2)).unwrap(), damaged);
        close(h, w).await;
    }
}

#[tokio::test]
async fn selected_bytes_and_a_zero_filled_hole_cannot_verify_a_cross_file_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "missing-prefix",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![Entry::Skip(2), f.selected("b", 2, true)],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 2, b"ab").await.unwrap();
    // 未选文件的真实内容恰好为零。即使磁盘内容能通过哈希，也必须收到该区间。
    let unit = v1(0, b"\0\0ab");
    assert_eq!(fs::read(piece(&f, 0)).unwrap(), b"\0\0ab");
    for incomplete in [v1(2, b"ab"), unit.clone()] {
        assert_eq!(h.verify_unit(&d, incomplete).await, Err(Error::NotVerified));
    }
    assert!(fs::read(f.path("b")).unwrap().is_empty());
    assert!(h.units(id).await.unwrap().is_empty());
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.written, s.verified, s.recoverable, s.shareable),
        (2, 0, 0, 0)
    );

    write(&h, &d, 0, b"\0\0").await.unwrap();
    h.verify_unit(&d, unit).await.unwrap();
    assert_eq!(fs::read(f.path("b")).unwrap(), b"ab");
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.written, s.verified, s.recoverable, s.shareable),
        (2, 2, 2, 0)
    );
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn failed_piece_does_not_reach_outputs_and_short_last_record_is_not_padded() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "tail",
            Layout::Torrent {
                piece_length: 8,
                entries: vec![
                    Entry::Skip(1),
                    f.selected("empty", 0, true),
                    f.selected("b", 2, true),
                    Entry::Skip(2),
                ],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"aXXde").await.unwrap();
    assert_eq!(
        h.verify_unit(&d, v1(0, b"abcde")).await,
        Err(Error::NotVerified)
    );
    assert!(fs::read(f.path("b")).unwrap().is_empty());
    assert_eq!(h.snapshot(id).await.unwrap().task.written, 0);
    write(&h, &d, 0, b"abcde").await.unwrap();
    h.verify_unit(&d, v1(0, b"abcde")).await.unwrap();
    assert_eq!(fs::read(piece(&f, 0)).unwrap(), b"abcde");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"bc");
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn padding_is_materialized_only_inside_a_real_cross_file_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "pad",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![
                    Entry::Skip(1),
                    f.selected("b", 2, true),
                    Entry::Padding(1),
                    f.selected("c", 1, true),
                    Entry::Padding(3),
                ],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abc").await.unwrap();
    h.verify_unit(&d, v1(0, b"abc\0")).await.unwrap();
    assert_eq!(progress(&h, id).await, [None, Some(2), Some(0)]);
    write(&h, &d, 4, b"x").await.unwrap();
    h.verify_unit(&d, v1(4, b"x\0\0\0")).await.unwrap();
    assert_eq!(progress(&h, id).await, [None, Some(2), Some(1)]);
    assert_eq!(fs::read(piece(&f, 0)).unwrap(), b"abc\0");
    assert_eq!(fs::read(f.path("c")).unwrap(), b"x");
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn change_selection_keeps_all_records_but_only_grants_selected_pieces() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    assert_eq!(progress(&h, id).await, [None, Some(8), None]);
    let original = parts_dir(&f);
    let choose = |a, b, c| Command::SelectBt {
        expected: None,
        task: id,
        outputs: vec![a, b, c],
    };
    assert_eq!(
        apply(&h, choose(None, None, None)).await,
        Err(Error::InvalidInput)
    );
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    apply(&h, choose(Some(f.path("a")), Some(f.path("b")), None))
        .await
        .unwrap();
    assert_eq!(parts_dir(&f), original);
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(10), 10, 8)
    );
    apply(
        &h,
        choose(Some(f.path("a")), Some(f.path("b")), Some(f.path("c"))),
    )
    .await
    .unwrap();
    assert_eq!(parts_dir(&f), original);
    assert_eq!(fs::read(f.path("c")).unwrap(), b"UV");
    assert_eq!(progress(&h, id).await, [Some(2), Some(8), Some(2)]);
    check_parts(&f);
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(16), 12, 12)
    );
    assert_ne!(s.download, Download::Completed);
    apply(&h, choose(None, None, Some(f.path("c"))))
        .await
        .unwrap();
    assert_eq!(parts_dir(&f), original);
    check_parts(&f);
    assert_eq!(h.units(id).await.unwrap(), vec![v1(8, b"ghUV")]);
    assert_eq!(progress(&h, id).await, [None, None, Some(2)]);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    close(h, w).await;
    let (h, w) = f.open().await;
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(6), 2, 0)
    );
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 12, b"WXYZ").await.unwrap();
    h.verify_unit(&d, v1(12, b"WXYZ")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    assert_eq!(fs::read(f.path("c")).unwrap(), b"UVWXYZ");
    apply(
        &h,
        choose(Some(f.path("a")), Some(f.path("b")), Some(f.path("c"))),
    )
    .await
    .unwrap();
    // 重新选回已保留的 A 和 B。磁盘上虽然有原文，但已经丢弃的片不能凭此置位。
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(8, b"ghUV"), v1(12, b"WXYZ")]
    );
    assert_eq!(parts_dir(&f), original);
    check_parts(&f);
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(4, b"cdef"), (0, b"XYab")] {
        write(&h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    check_parts(&f);
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 16);
    close(h, w).await;
}

#[tokio::test]
async fn unchanged_selection_ignores_padding_and_keeps_the_active_lease() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "same",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![f.selected("a", 2, true), Entry::Padding(2), Entry::Skip(4)],
            },
        ),
    )
    .await;
    let lease = h.download_ready(id).await.unwrap();
    write(&h, &lease, 0, b"ab").await.unwrap();
    let command = Command::SelectBt {
        expected: None,
        task: id,
        outputs: vec![Some(f.path("a")), None],
    };
    tokio::time::timeout_at(deadline(), apply(&h, command))
        .await
        .unwrap()
        .unwrap();
    assert!(!lease.is_cancelled());
    h.verify_unit(&lease, v1(0, b"ab\0\0")).await.unwrap();
    h.complete(&lease).await.unwrap();
    drop(lease);
    close(h, w).await;
}

#[tokio::test]
async fn inactive_crossings_do_not_hide_selected_pieces() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let original = parts_dir(&f);
    apply(
        &h,
        Command::SelectBt {
            expected: None,
            task: id,
            outputs: vec![Some(f.path("a")), None, None],
        },
    )
    .await
    .unwrap();
    close(h, w).await;
    // 片 2 只涉及已经取消的 B、C，这两份历史输出缺失不影响当前的 A。
    fs::remove_file(f.path("b")).unwrap();
    fs::remove_file(f.path("c")).unwrap();
    let (h, w) = f.open().await;
    prepare(&h, id, 2).await.unwrap();
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(2), 2, 0)
    );
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(parts_dir(&f), original);
    check_parts(&f);
    assert!(!f.path("b").exists() && !f.path("c").exists());
    assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"XYab")]);
    close(h, w).await;
}

#[tokio::test]
async fn reselect_rolls_back_new_conflicts_and_repairs_a_retained_path_from_parts() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    fs::write(f.path("c"), b"foreign").unwrap();
    let select_all = || Command::SelectBt {
        expected: None,
        task: id,
        outputs: vec![Some(f.path("a")), Some(f.path("b")), Some(f.path("c"))],
    };
    assert_eq!(apply(&h, select_all()).await, Err(Error::Conflict));
    assert!(!f.path("a").exists());
    assert_eq!(fs::read(f.path("c")).unwrap(), b"foreign");
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    check_parts(&f);
    fs::rename(f.path("c"), f.path("other")).unwrap();
    apply(&h, select_all()).await.unwrap();
    apply(
        &h,
        Command::SelectBt {
            expected: None,
            task: id,
            outputs: vec![None, Some(f.path("b")), Some(f.path("c"))],
        },
    )
    .await
    .unwrap();
    fs::rename(f.path("a"), f.path("old-a")).unwrap();
    fs::write(f.path("a"), b"xx").unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.selected_size, Some(14));
    apply(&h, select_all()).await.unwrap();
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.path("old-a")).unwrap(), b"XY");
    assert_eq!(h.snapshot(id).await.unwrap().task.selected_size, Some(16));
    close(h, w).await;
}

#[tokio::test]
async fn selecting_more_files_preserves_existing_ordinary_piece_progress() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    close(h, w).await;
    write_with_changed_mtime(&f.path("b"), b"abXXefgh");
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    // 补选 A 只会从整片文件重新投影交界。B 的普通片沿用已提交的进度。
    apply(
        &h,
        Command::SelectBt {
            expected: None,
            task: id,
            outputs: vec![Some(f.path("a")), Some(f.path("b")), None],
        },
    )
    .await
    .unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 10);
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_buffer(buffer(&h, id, 6..8).await, b"ef").await;
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(0, b"XYab"), v1(4, b"cdef"), v1(8, b"ghUV")]
    );
    close(h, w).await;
}

#[tokio::test]
async fn replaced_piece_is_recovered_and_only_the_managed_copy_is_removed() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let original = parts_dir(&f);
    close(h, w).await;
    fs::rename(original.join("0"), f.path("old")).unwrap();
    fs::write(original.join("0"), b"XYab").unwrap();
    let (h, w) = f.open().await;
    prepare(&h, id, 16).await.unwrap();
    let task = h.snapshot(id).await.unwrap().task;
    assert_eq!((task.recoverable, task.shareable), (16, 16));
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    assert_eq!(parts_dir(&f), original);
    apply(&h, Command::Remove(id)).await.unwrap();
    assert!(!original.exists());
    assert_eq!(fs::read(f.path("old")).unwrap(), b"XYab");
    close(h, w).await;
}

#[tokio::test]
async fn parts_created_lazily_and_purged_with_retained_outputs_after_restart() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "independent",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![Entry::Skip(2), Entry::Skip(2), f.selected("c", 4, true)],
            },
        ),
    )
    .await;
    let choose = |a| Command::SelectBt {
        expected: None,
        task: id,
        outputs: vec![a, None, Some(f.path("c"))],
    };
    let has_parts =
        || fs::read_dir(f.path(".parts")).is_ok_and(|mut entries| entries.next().is_some());
    assert!(!has_parts());
    apply(&h, choose(Some(f.path("a")))).await.unwrap();
    assert!(!has_parts());
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"XYab").await.unwrap();
    let parts = piece(&f, 0);
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    drop(d);
    apply(&h, choose(None)).await.unwrap();
    assert_eq!(fs::read(&parts).unwrap(), b"XYab");
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    close(h, w).await;
    let (h, w) = f.open().await;
    assert!(h.units(id).await.unwrap().is_empty());
    let d = h.download_ready(id).await.unwrap();
    assert_eq!(write(&h, &d, 0, b"FFFF").await, Err(Error::InvalidInput));
    drop(d);
    assert_eq!(fs::read(&parts).unwrap(), b"XYab");
    fs::write(f.path("b"), b"user").unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(!has_parts());
    assert!(!f.path("a").exists() && !f.path("c").exists());
    assert_eq!(fs::read(f.path("b")).unwrap(), b"user");
    close(h, w).await;
}

#[tokio::test]
async fn purge_forgets_offline_retained_outputs_and_removes_accessible_parts() {
    let f = Store::new();
    fs::create_dir(f.path("volume")).unwrap();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "volume",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![f.selected("a", 2, true), f.selected("volume/b", 2, true)],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"XYab").await.unwrap();
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    drop(d);
    apply(
        &h,
        Command::SelectBt {
            expected: None,
            task: id,
            outputs: vec![Some(f.path("a")), None],
        },
    )
    .await
    .unwrap();
    let parts = parts_dir(&f);
    fs::rename(f.path("volume"), f.path("offline")).unwrap();
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(!f.path("a").exists() && !parts.exists());
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
    fs::rename(f.path("offline"), f.path("volume")).unwrap();
    let (h, w) = f.open().await;
    assert!(h.task_ids().await.unwrap().is_empty());
    assert_eq!(fs::read(f.path("volume/b")).unwrap(), b"ab");
    close(h, w).await;
}

#[tokio::test]
async fn live_parts_loss_invalidates_only_the_missing_piece_at_next_resume() {
    use download_kernel::controller::Target;

    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let old = buffer(&h, id, 0..4).await;
    fs::remove_file(piece(&f, 0)).unwrap();
    assert_buffer(old, b"XYab").await;
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
    apply(&h, Command::Pause(Target::Task(id))).await.unwrap();
    apply(&h, Command::Resume(Target::Task(id))).await.unwrap();
    prepare(&h, id, 16).await.unwrap();
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(8, b"ghUV"), v1(12, b"WXYZ")]
    );
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!((s.recoverable, s.shareable), (12, 12));
    assert!(!piece(&f, 0).exists());
    close(h, w).await;
}

#[tokio::test]
async fn short_last_piece_arrives_first_and_blocks_interleave_without_moving_records() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "unordered",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![
                    f.selected("a", 1, true),
                    f.selected("b", 4, true),
                    f.selected("c", 2, true),
                ],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    // 片 1 只有三个字节，先写它的中间块，再写片 0 的尾块。
    for (start, bytes) in [(5, &b"f"[..]), (2, b"cd"), (4, b"e"), (6, b"g"), (0, b"ab")] {
        write(&h, &d, start, bytes).await.unwrap();
    }
    assert_eq!(fs::read(piece(&f, 0)).unwrap(), b"abcd");
    assert_eq!(fs::read(piece(&f, 1)).unwrap(), b"efg");
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!((state.written, state.verified, state.shareable), (7, 0, 0));
    h.verify_unit(&d, v1(0, b"abcd")).await.unwrap();
    h.verify_unit(&d, v1(4, b"efg")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 7);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"bcde");
    let mut upload = buffer(&h, id, 4..7).await;
    upload
        .send(|bytes| {
            assert_eq!(bytes, b"efg");
            Ok(3)
        })
        .await
        .unwrap();
    drop(upload);
    close(h, w).await;
}

#[tokio::test]
async fn uncommitted_record_is_not_a_checkpoint_and_retry_reuses_its_space() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(&h, add(Bt, "retry", layout(&f, true))).await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 8, b"ghUV").await.unwrap();
    write(&h, &d, 0, b"XYab").await.unwrap();
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    drop(d);
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(h.units(id).await.unwrap(), vec![v1(0, b"XYab")]);
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 4);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 8, b"ghUV").await.unwrap();
    h.verify_unit(&d, v1(8, b"ghUV")).await.unwrap();
    check_parts(&f);
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn older_database_is_rejected_before_opening_any_output_or_parts() {
    let f = Store::new();
    let (h, w) = f.open().await;
    download(&f, &h, true).await;
    close(h, w).await;
    let parts = piece(&f, 0);
    fs::write(&parts, b"XYabghUV").unwrap();
    fs::remove_file(f.path("a")).unwrap();
    let db = f.path("tasks.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .pragma_update(None, "user_version", 4)
        .unwrap();
    let before = fs::read(&db).unwrap();
    assert_eq!(f.try_open().await.err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(&db).unwrap(), before);
    assert_eq!(piece(&f, 0), parts);
    assert_eq!(fs::read(&parts).unwrap(), b"XYabghUV");
    assert!(!f.path("a").exists());
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn missing_crossing_is_not_reassembled_from_matching_outputs() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    let parts = piece(&f, 0);
    fs::remove_file(&parts).unwrap();
    let (h, w) = f.open().await;
    prepare(&h, id, 16).await.unwrap();
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(8, b"ghUV"), v1(12, b"WXYZ")]
    );
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!((state.recoverable, state.shareable), (12, 12));
    assert!(!parts.exists());
    assert_eq!(piece(&f, 0), parts);
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"XYab").await.unwrap();
    h.verify_unit(&d, v1(0, b"XYab")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    check_parts(&f);
    close(h, w).await;
}

#[tokio::test]
async fn recovered_private_piece_is_read_without_rechecking_its_hash() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    fs::write(piece(&f, 2), b"XhUV").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    assert_buffer(buffer(&h, id, 0..4).await, b"XYab").await;
    assert_buffer(buffer(&h, id, 8..12).await, b"XhUV").await;
    assert_eq!(h.units(id).await.unwrap().len(), 4);
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[tokio::test]
async fn bt_speed_counts_complete_blocks_before_write_and_excludes_disk_replays() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "rate",
            Layout::Torrent {
                piece_length: 128,
                entries: vec![f.selected("a", 64, true), Entry::Skip(64)],
            },
        ),
    )
    .await;
    let lease = h.download_ready(id).await.unwrap();
    let mut window = lease.try_reserve(DiskId(1), 0..64, deadline()).unwrap();
    window.transfer(32, Ok).await.unwrap();
    tokio::time::pause();
    let tick = || async {
        tokio::time::advance(Duration::from_millis(550)).await;
        tokio::task::yield_now().await;
    };
    tick().await;
    let view = h.snapshot(id).await.unwrap();
    assert_eq!((view.task.written, view.rates.download_rate), (0, 0));
    window.transfer(32, Ok).await.unwrap();
    tick().await;
    let view = h.snapshot(id).await.unwrap();
    assert_eq!(view.task.written, 0);
    assert!(view.rates.download_rate > 0);
    for _ in 0..4 {
        tick().await;
    }
    assert_eq!(h.snapshot(id).await.unwrap().rates.download_rate, 0);
    tokio::time::resume();
    h.write(window, vec![1; 64]).await.unwrap();
    let view = h.snapshot(id).await.unwrap();
    assert_eq!(
        (view.task.written, view.task.shareable, view.task.verified),
        (64, 0, 0)
    );
    tokio::time::pause();
    tick().await;
    assert_eq!(h.snapshot(id).await.unwrap().rates.download_rate, 0);
    tokio::time::resume();
    write(&h, &lease, 64, &[2; 64]).await.unwrap();
    tokio::time::pause();
    tick().await;
    let view = h.snapshot(id).await.unwrap();
    assert!(view.rates.download_rate > 0);
    assert_eq!(view.task.written, 64);
    tokio::time::resume();
    let bytes = [vec![1; 64], vec![2; 64]].concat();
    h.verify_unit(&lease, v1(0, &bytes)).await.unwrap();
    let view = h.snapshot(id).await.unwrap();
    assert_eq!(
        (view.task.written, view.task.shareable, view.task.verified),
        (64, 0, 64)
    );
    assert_eq!(fs::read(f.path("a")).unwrap(), vec![1; 64]);
    drop(lease);
    close(h, w).await;
}

#[tokio::test]
async fn bad_middle_piece_rolls_back_only_its_own_progress() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "rollback",
            Layout::Torrent {
                piece_length: 4,
                entries: vec![f.selected("a", 6, true), f.selected("b", 6, true)],
            },
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    for (at, data) in [(0, b"abcd"), (8, b"ijkl")] {
        write(&h, &d, at, data).await.unwrap();
        h.verify_unit(&d, v1(at, data)).await.unwrap();
    }
    write(&h, &d, 4, b"XXXX").await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.written, 12);
    assert_eq!(
        h.verify_unit(&d, v1(4, b"efgh")).await,
        Err(Error::NotVerified)
    );
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!((s.written, s.verified, s.shareable), (8, 8, 8));
    assert_eq!(
        h.upload_ready(id, 4..8).await.err(),
        Some(Error::NotVerified)
    );
    write(&h, &d, 4, b"efgh").await.unwrap();
    h.verify_unit(&d, v1(4, b"efgh")).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.written, 12);
    assert_buffer(buffer(&h, id, 5..7).await, b"fg").await;
    drop(d);
    close(h, w).await;
}
