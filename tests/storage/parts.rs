//! 用真实文件和原始逻辑偏移验证整片存储，不复用被测的槽位计算逻辑。
use super::*;

fn path(f: &Store) -> PathBuf {
    let parts: Vec<_> = fs::read_dir(&f.0)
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
    assert_eq!(fs::read(path(f)).unwrap(), b"XYabghUV");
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
async fn corrupt_or_short_slot_is_revoked_in_isolation_and_refilled_in_place() {
    for damaged in [b"XYabBAD!".as_slice(), b"XYabg"] {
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
        assert_eq!(fs::read(path(&f)).unwrap(), b"XYabghUV");
        close(h, w).await;
    }
}

#[tokio::test]
async fn failed_piece_does_not_reach_outputs_and_short_last_slot_is_not_padded() {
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
    assert_eq!(fs::read(path(&f)).unwrap(), b"abcde");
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
    assert_eq!(fs::read(path(&f)).unwrap(), b"abc\0");
    assert_eq!(fs::read(f.path("c")).unwrap(), b"x");
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn change_selection_reuses_slots_then_compacts_by_original_piece_number() {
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
    assert_eq!(fs::read(path(&f)).unwrap(), b"XYabghUV");
    let s = h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (s.selected_size, s.recoverable, s.shareable),
        (Some(16), 12, 12)
    );
    assert_ne!(s.download, Download::Completed);
    apply(&h, choose(None, None, Some(f.path("c"))))
        .await
        .unwrap();
    assert_eq!(fs::read(path(&f)).unwrap(), b"ghUV");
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
    assert_eq!(&fs::read(path(&f)).unwrap()[4..], b"ghUV");
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(4, b"cdef"), (0, b"XYab")] {
        write(&h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    h.complete(&d).await.unwrap();
    drop(d);
    assert_eq!(fs::read(path(&f)).unwrap(), b"XYabghUV");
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
    assert_eq!(fs::read(path(&f)).unwrap(), b"XYabghUV");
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
    fs::write(&original, b"XYabghUV").unwrap();
    let (h, w) = f.open().await;
    assert_eq!(
        h.units(id).await.unwrap(),
        vec![v1(4, b"cdef"), v1(12, b"WXYZ")]
    );
    apply(&h, Command::Remove(id)).await.unwrap();
    assert_eq!(path(&f), original);
    assert_eq!(fs::read(original).unwrap(), b"XYabghUV");
    close(h, w).await;
}

#[tokio::test]
async fn unselected_crossing_creates_no_slot_and_is_removed_on_deselection() {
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
        old.send(|_| panic!("lost slot reached network"))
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
