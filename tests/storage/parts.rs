//! 用真实文件和原始逻辑偏移验证整片存储，不复用被测的记录解析逻辑。
use super::*;

#[path = "parts/lifecycle.rs"]
mod lifecycle;

#[cfg(any(unix, windows))]
#[path = "parts/retired.rs"]
mod retired;

fn record(index: u32, data: &[u8]) -> Vec<u8> {
    let mut result = index.to_be_bytes().to_vec();
    result.extend_from_slice(&(data.len() as u32).to_be_bytes());
    result.extend_from_slice(data);
    result
}

fn received() -> Vec<u8> {
    [record(2, b"ghUV"), record(0, b"XYab")].concat()
}

fn path(f: &Store) -> PathBuf {
    parts_path(f.0.path())
}

fn parts_path(dir: &std::path::Path) -> PathBuf {
    let parts: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|v| v == "parts"))
        .collect();
    assert_eq!(parts.len(), 1);
    parts[0].clone()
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
    assert_eq!(fs::read(path(f)).unwrap(), received());
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    assert_eq!(f.path("a").exists(), all);
    assert_eq!(f.path("c").exists(), all);
    let snapshot = h.snapshot(id).await.unwrap().task;
    assert_eq!(snapshot.written, if all { 16 } else { 8 });
    assert_eq!(snapshot.shareable, if all { 16 } else { 4 });
    id
}

#[tokio::test]
async fn full_selection_survives_restart_and_remove_keeps_outputs_only() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let parts = path(&f);
    close(h, w).await;
    fs::remove_file(f.path("a")).unwrap();
    fs::write(f.path("b"), b"xxcdefyy").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(fs::read(f.path("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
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
    assert_eq!(fs::read(f.path("b")).unwrap(), b"abcdefgh");
    close(h, w).await;
}

#[tokio::test]
async fn damaged_read_only_projection_blocks_only_its_task_and_retries_on_restart() {
    use download_kernel::controller::Target;

    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    let healthy = create(&h, add(Http, "healthy", Layout::Stream(f.path("healthy")))).await;
    close(h, w).await;

    // 首片能复核，中间普通片内容有误，第三片必须从 .parts 修复。
    // 失败时前缀也不能进入协议位图，复核不完整时不应提前删除普通片证据。
    let output = f.path("b");
    fs::write(&output, b"abXXefyy").unwrap();
    let original = output.metadata().unwrap().permissions();
    let mut readonly = original.clone();
    readonly.set_readonly(true);
    fs::set_permissions(&output, readonly).unwrap();
    if fs::File::options().write(true).open(&output).is_ok() {
        // 特权进程可能绕过文件权限，无法通过权限位注入此故障。
        fs::set_permissions(&output, original).unwrap();
        return;
    }
    let (h, w) = f.open().await;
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

    assert_eq!(fs::read(path(&f)).unwrap(), received());
    assert_eq!(fs::read(&output).unwrap(), b"abXXefyy");
    fs::set_permissions(&output, original).unwrap();
    // 用户恢复普通片后，跨文件片的缺口仍由内核根据 .parts 补齐。
    fs::write(&output, b"abcdefyy").unwrap();
    let (h, w) = f.open().await;
    let view = h.snapshot(id).await.unwrap();
    assert!(!view.recovery_blocked);
    assert_eq!(view.priority, 42);
    assert_eq!(view.task.download, Download::Completed);
    assert_eq!((view.task.recoverable, view.task.shareable), (8, 4));
    assert_eq!(h.units(id).await.unwrap().len(), 3);
    assert_eq!(fs::read(&output).unwrap(), b"abcdefgh");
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
    assert!(h.snapshot(id).await.unwrap().recovery_blocked);
    assert_eq!(h.download_ready(id).await.err(), Some(Error::Storage));
    // 挂载点恢复后，移除任务只清理自身的 .parts，保留真实输出。
    fs::rename(f.path("offline"), f.path("outputs")).unwrap();
    apply(&h, Command::Remove(id)).await.unwrap();
    assert_eq!(fs::read(f.path("outputs/b")).unwrap(), b"ab");
    assert_eq!(fs::read_dir(f.path("outputs")).unwrap().count(), 1);
    assert!(h.task_ids().await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test]
async fn missing_parts_never_reassembled_even_with_all_outputs_present() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    fs::remove_file(path(&f)).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(fs::metadata(path(&f)).unwrap().len(), 0);
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(12, b"WXYZ")]
    );
    let s = h.snapshot(id).await.unwrap().task;
    assert_ne!(s.download, Download::Completed);
    assert_eq!((s.recoverable, s.shareable), (8, 8));
    let parts = path(&f);
    apply(&h, Command::Purge(id)).await.unwrap();
    assert!(!parts.exists());
    assert!(!f.path("b").exists());
    close(h, w).await;
}

#[tokio::test]
async fn bad_body_or_incomplete_record_preserves_valid_prefix_and_can_be_retried() {
    for suffix in [
        record(2, b"BAD!"),
        record(2, b"ghUV")[..9].to_vec(),
        record(2, b"ghUV")[..5].to_vec(),
        record(0, b"XYab"),
        record(u32::MAX, b"ghUV"),
        record(2, b""),
        [2u32.to_be_bytes(), u32::MAX.to_be_bytes()].concat(),
    ] {
        let damaged = [record(0, b"XYab"), suffix].concat();
        let f = Store::new();
        let (h, w) = f.open().await;
        let id = download(&f, &h, false).await;
        close(h, w).await;
        fs::write(path(&f), damaged).unwrap();
        let (h, w) = f.open().await;
        assert_eq!(
            h.units(id).await.unwrap(),
            vec![v1(0, b"XYab"), v1(4, b"cdef")]
        );
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 6);
        let d = h.download_ready(id).await.unwrap();
        write(&h, &d, 8, b"ghUV").await.unwrap();
        h.verify_unit(&d, v1(8, b"ghUV")).await.unwrap();
        h.complete(&d).await.unwrap();
        drop(d);
        assert_eq!(
            fs::read(path(&f)).unwrap(),
            [record(0, b"XYab"), record(2, b"ghUV")].concat()
        );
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
    assert_eq!(fs::read(path(&f)).unwrap(), record(0, b"\0\0ab"));
    for incomplete in [v1(2, b"ab"), unit.clone()] {
        assert_eq!(h.verify_unit(&d, incomplete).await, Err(Error::NotVerified));
    }
    assert!(fs::read(f.path("b")).unwrap().is_empty());
    assert!(h.units(id).await.unwrap().is_empty());
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.written, s.verified, s.recoverable, s.shareable),
        (0, 0, 0, 0)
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
    assert_eq!(fs::read(path(&f)).unwrap(), record(0, b"abcde"));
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
    write(&h, &d, 4, b"x").await.unwrap();
    h.verify_unit(&d, v1(4, b"x\0\0\0")).await.unwrap();
    assert_eq!(fs::read(path(&f)).unwrap(), record(0, b"abc\0"));
    assert_eq!(fs::read(f.path("c")).unwrap(), b"x");
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn change_selection_reuses_records_then_compacts_by_original_piece_number() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    let original = path(&f);
    let choose = |a, b, c| Command::SelectBt {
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
    assert_eq!(path(&f), original);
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
    assert_eq!(path(&f), original);
    assert_eq!(fs::read(f.path("c")).unwrap(), b"UV");
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(16), 12, 12)
    );
    assert_ne!(s.download, Download::Completed);
    apply(&h, choose(None, None, Some(f.path("c"))))
        .await
        .unwrap();
    let compact = path(&f);
    assert_eq!(fs::read(&compact).unwrap(), record(2, b"ghUV"));
    assert_eq!(h.units(id).await.unwrap(), vec![v1(8, b"ghUV")]);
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
    assert_eq!(path(&f), compact);
    assert_eq!(fs::read(&compact).unwrap(), record(2, b"ghUV"));
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(4, b"cdef"), (0, b"XYab")] {
        write(&h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 16);
    close(h, w).await;
}

#[tokio::test]
async fn reselect_rejects_foreign_files_and_rolls_back_new_outputs() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    fs::write(f.path("c"), b"foreign").unwrap();
    let select_all = || Command::SelectBt {
        task: id,
        outputs: vec![Some(f.path("a")), Some(f.path("b")), Some(f.path("c"))],
    };
    assert_eq!(apply(&h, select_all()).await, Err(Error::Conflict));
    assert!(!f.path("a").exists());
    assert_eq!(fs::read(f.path("c")).unwrap(), b"foreign");
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    fs::rename(f.path("c"), f.path("other")).unwrap();
    apply(&h, select_all()).await.unwrap();
    apply(
        &h,
        Command::SelectBt {
            task: id,
            outputs: vec![None, Some(f.path("b")), Some(f.path("c"))],
        },
    )
    .await
    .unwrap();
    fs::rename(f.path("a"), f.path("old-a")).unwrap();
    fs::write(f.path("a"), b"xx").unwrap();
    assert_eq!(apply(&h, select_all()).await, Err(Error::FileChanged));
    assert_eq!(fs::read(f.path("a")).unwrap(), b"xx");
    assert_eq!(h.snapshot(id).await.unwrap().task.selected_size, Some(14));
    close(h, w).await;
}

#[tokio::test]
async fn replaced_parts_are_never_adopted_or_deleted_even_with_matching_contents() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let original = path(&f);
    close(h, w).await;
    fs::rename(&original, f.path("old")).unwrap();
    fs::write(&original, received()).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(12, b"WXYZ")]
    );
    apply(&h, Command::Remove(id)).await.unwrap();
    assert_eq!(path(&f), original);
    assert_eq!(fs::read(original).unwrap(), received());
    close(h, w).await;
}

#[tokio::test]
async fn unselected_crossing_creates_no_record_and_is_removed_on_deselection() {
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
        task: id,
        outputs: vec![a, None, Some(f.path("c"))],
    };
    let has_parts = || {
        fs::read_dir(&f.0)
            .unwrap()
            .any(|e| e.unwrap().path().extension().is_some_and(|s| s == "parts"))
    };
    assert!(!has_parts());
    apply(&h, choose(Some(f.path("a")))).await.unwrap();
    assert!(has_parts());
    apply(&h, choose(None)).await.unwrap();
    assert!(!has_parts());
    assert!(f.path("a").exists());
    close(h, w).await;
}

#[tokio::test]
async fn live_parts_loss_revokes_prefetch_and_rechecks_independent_units() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let mut old = buffer(&h, id, 0..4).await;
    fs::remove_file(path(&f)).unwrap();
    assert!(
        old.send(|_| panic!("lost record reached network"))
            .await
            .is_err()
    );
    drop(old);
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(12, b"WXYZ")]
    );
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!((s.recoverable, s.shareable), (8, 8));
    assert_eq!(fs::metadata(path(&f)).unwrap().len(), 0);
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
    let raw = fs::read(path(&f)).unwrap();
    assert_eq!(
        &raw,
        b"\x00\x00\x00\x01\x00\x00\x00\x03efg\x00\x00\x00\x00\x00\x00\x00\x04abcd"
    );
    assert_eq!(h.snapshot(id).await.unwrap().task.written, 0);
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
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn raw_slots_upgrade_only_after_atomic_claim_switch_and_reopen() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    close(h, w).await;
    let old = path(&f);
    fs::write(&old, b"XYabghUV").unwrap();
    {
        let db = rusqlite::Connection::open(f.path("tasks.db")).unwrap();
        let raw: Vec<u8> = db
            .query_row("SELECT state FROM tasks", [], |r| r.get(0))
            .unwrap();
        let mut state: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(
            state["manifest"]
                .as_object_mut()
                .unwrap()
                .remove("indexed_parts"),
            Some(true.into())
        );
        db.execute(
            "UPDATE tasks SET state=?1",
            [serde_json::to_vec(&state).unwrap()],
        )
        .unwrap();
        db.execute_batch(
            "PRAGMA user_version=4; CREATE TRIGGER fail_migration BEFORE UPDATE ON layout_claims
            BEGIN SELECT RAISE(ABORT, 'cannot switch file'); END;",
        )
        .unwrap();
    }
    assert_eq!(f.try_open().await.err(), Some(Error::Storage));
    assert_eq!(path(&f), old);
    assert_eq!(fs::read(&old).unwrap(), b"XYabghUV");
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .execute_batch("DROP TRIGGER fail_migration")
        .unwrap();
    for _ in 0..2 {
        let (h, w) = f.open().await;
        assert!(!old.exists());
        assert_eq!(
            fs::read(path(&f)).unwrap(),
            [record(0, b"XYab"), record(2, b"ghUV")].concat()
        );
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
        close(h, w).await;
        let db = rusqlite::Connection::open(f.path("tasks.db")).unwrap();
        let version: i32 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 5);
    }
}

#[tokio::test]
async fn bad_first_payload_does_not_hide_the_following_valid_piece() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, false).await;
    close(h, w).await;
    let mut bytes = received();
    bytes[8] ^= 1;
    fs::write(path(&f), bytes).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(0, b"XYab"), v1(4, b"cdef")]
    );
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 8, b"ghUV").await.unwrap();
    h.verify_unit(&d, v1(8, b"ghUV")).await.unwrap();
    assert_eq!(fs::read(path(&f)).unwrap(), received());
    drop(d);
    close(h, w).await;
}
