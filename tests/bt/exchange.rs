use super::*;

#[tokio::test]
async fn sealed_piece_survives_failed_checkpoint_without_overwrite_or_second_download() {
    let dir = Fixture::new().await.close().await;
    // 首次保存进度时注入故障，随后用任务优先级切换关闭故障。事务回滚不能清除注入条件。
    rusqlite::Connection::open(dir.path().join("kernel.db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_piece BEFORE INSERT ON task_resume
             WHEN NEW.progress IS NOT NULL AND EXISTS(
                SELECT 1 FROM tasks WHERE id=NEW.task AND json_extract(CAST(state AS TEXT),'$.priority')<>42)
             BEGIN SELECT RAISE(FAIL, 'failed unit'); END;",
        )
        .unwrap();
    let f = Fixture::open(dir).await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(
        job.await.unwrap(),
        Err(BtError::Kernel(download_kernel::Error::Storage))
    );
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.recoverable, state.shareable), (0, 0));
    f.h.submit(Command::Priority(t.id(), 42))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 4);
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcd");
    f.close().await;
}

#[tokio::test]
async fn failed_piece_never_publishes_and_retry_splits_large_piece_at_block_limit() {
    let f = Fixture::new().await;
    let data = vec![0x76; 16387];
    let t = f.task(&data, 32768).await;
    for corrupt in [true, false] {
        let (mut s, job) = outbound(&t).await;
        start(&mut s, 0x80, 0).await;
        assert_eq!(read(&mut s).await, request(6, 0, 0, 16384));
        send(&mut s, &piece(0, 0, &data[..16384])).await;
        assert_eq!(read(&mut s).await, request(6, 0, 16384, 3));
        let snapshot = f.h.snapshot(t.id()).await.unwrap().task;
        assert_eq!((snapshot.shareable, snapshot.recoverable), (0, 0));
        send(
            &mut s,
            &piece(0, 16384, if corrupt { b"bad" } else { b"vvv" }),
        )
        .await;
        if corrupt {
            assert_eq!(job.await.unwrap(), Err(BtError::Integrity(0)));
            assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
            assert!(f.h.units(t.id()).await.unwrap().is_empty());
        } else {
            assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
            assert_eq!(read(&mut s).await, [3]);
            drop(s);
            job.await.unwrap().unwrap();
        }
    }
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), data);
    f.close().await;
}

#[tokio::test]
async fn out_of_order_cross_file_blocks_are_projected_only_after_the_missing_head_arrives() {
    let f = Fixture::new().await;
    let data = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beed6:lengthi2e4:pathl1:ceee",
        b"XYabUV",
        8,
    );
    let t = Torrent::parse(&data)
        .unwrap()
        .add(
            &f.h,
            vec![f.selected("a", 2), Entry::Skip(2), f.selected("c", 2)],
            false,
        )
        .await
        .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 2));
    let (mut other, second) = outbound(&t).await;
    start(&mut other, 0x80, 0).await;
    assert_eq!(read(&mut other).await, request(6, 0, 2, 2));
    send(&mut other, &piece(0, 2, b"ab")).await;
    assert_eq!(read(&mut other).await, request(6, 0, 4, 2));
    assert_eq!(&fs::read(parts_path(&f, 0)).unwrap()[2..], b"ab");
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
    send(&mut other, &piece(0, 4, b"UV")).await;
    expect_quiet(&other).await;
    drop(other);
    second.await.unwrap().unwrap();
    timeout(TIME, async {
        while f.h.window_usage().bytes != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(&fs::read(parts_path(&f, 0)).unwrap()[2..], b"abUV");
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 2);
    assert!(fs::read(f.dir.path().join("c")).unwrap().is_empty());
    assert!(f.h.units(t.id()).await.unwrap().is_empty());
    send(&mut s, &piece(0, 0, b"XY")).await;
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(parts_path(&f, 0)).unwrap(), b"XYabUV");
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.dir.path().join("c")).unwrap(), b"UV");
    assert!(!f.dir.path().join("b").exists());
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 4);
    f.close().await;
}

#[tokio::test]
async fn corrupt_unselected_tail_blocks_selected_output_until_the_whole_piece_is_valid() {
    let f = Fixture::new().await;
    let data = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beed6:lengthi2e4:pathl1:ceee",
        b"XYabUV",
        8,
    );
    let t = Torrent::parse(&data)
        .unwrap()
        .add(
            &f.h,
            vec![Entry::Skip(2), f.selected("b", 2), Entry::Skip(2)],
            false,
        )
        .await
        .unwrap();
    let output = f.dir.path().join("b");
    for corrupt in [true, false] {
        let (mut s, job) = outbound(&t).await;
        start(&mut s, 0x80, 0).await;
        for (offset, bytes) in [(0, b"XY"), (2, b"ab")] {
            assert_eq!(read(&mut s).await, request(6, 0, offset, 2));
            send(&mut s, &piece(0, offset, bytes)).await;
        }
        // 已选 B 的全部字节都到了，仍须等待未选 C，并校验整个短尾片。
        assert_eq!(read(&mut s).await, request(6, 0, 4, 2));
        assert!(fs::read(&output).unwrap().is_empty());
        let state = f.h.snapshot(t.id()).await.unwrap().task;
        assert_eq!((state.written, state.verified, state.shareable), (2, 0, 0));
        send(&mut s, &piece(0, 4, if corrupt { b"U!" } else { b"UV" })).await;
        if corrupt {
            assert_eq!(job.await.unwrap(), Err(BtError::Integrity(0)));
            assert!(fs::read(&output).unwrap().is_empty());
            assert!(f.h.units(t.id()).await.unwrap().is_empty());
            let state = f.h.snapshot(t.id()).await.unwrap().task;
            assert_eq!(
                (state.verified, state.recoverable, state.shareable),
                (0, 0, 0)
            );
        } else {
            job.await.unwrap().unwrap();
        }
    }
    assert_eq!(fs::read(parts_path(&f, 0)).unwrap(), b"XYabUV");
    assert_eq!(fs::read(output).unwrap(), b"ab");
    assert!(!f.dir.path().join("a").exists() && !f.dir.path().join("c").exists());
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(state.download, Download::Completed);
    assert_eq!(
        (state.verified, state.recoverable, state.shareable),
        (2, 2, 0)
    );
    f.close().await;
}

#[tokio::test]
async fn private_boundary_bytes_are_hashed_but_entire_piece_is_hidden() {
    let f = Fixture::new().await;
    let data = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi6e4:pathl1:beee",
        b"XYabcdef",
        4,
    );
    let mut torrent = Torrent::preview(&data).unwrap();
    let hash = hex::encode(torrent.identity().sha1().unwrap());
    torrent.confirm_preview("11".repeat(32)).unwrap();
    assert_eq!(torrent.files()[1].path, ["x", "b"]);
    let t = torrent
        .add(&f.h, vec![Entry::Skip(2), f.selected("out", 6)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0).await;
    for (i, offset, part) in [(0, 0, &b"XY"[..]), (0, 2, b"ab"), (1, 0, b"cdef")] {
        assert_eq!(read(&mut s).await, request(6, i, offset, part.len() as u32));
        send(&mut s, &piece(i, offset, part)).await;
    }
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    let snapshot = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((snapshot.recoverable, snapshot.shareable), (6, 4));
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    // 即使请求落在所选文件内，该片另一半仍属于未选文件。
    send(&mut s, &request(6, 0, 2, 2)).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Wire));
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdef");
    assert_eq!(fs::read(parts_path(&f, 0)).unwrap(), b"XYab");
    assert_eq!(
        parts_path(&f, 0),
        f.dir.path().join(".parts").join(hash).join("0")
    );
    assert!(!f.dir.path().join("scratch").exists());
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        0
    );
    f.close().await;
}

#[tokio::test]
async fn new_layout_reuses_only_verified_crossings_and_records_them_on_restart() {
    let f = Fixture::new().await;
    let raw = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi8e4:pathl1:beed6:lengthi2e4:pathl1:ceee",
        b"XYabcdefghUV",
        4,
    );
    let mut before = Torrent::preview(&raw).unwrap();
    before.confirm_preview("22".repeat(32)).unwrap();
    let dir = f
        .dir
        .path()
        .join(".parts")
        .join(hex::encode(before.identity().sha1().unwrap()));
    let old = before
        .add(
            &f.h,
            vec![Entry::Skip(2), f.selected("old", 8), Entry::Skip(2)],
            false,
        )
        .await
        .unwrap();
    for (start, bytes) in [(0, b"XYab"), (8, b"ghUV")] {
        f.commit_piece(
            old.id(),
            start,
            bytes,
            download_kernel::storage::Evidence::BtSha1 {
                piece: Sha1::digest(bytes).into(),
            },
        )
        .await;
    }
    f.h.submit(Command::ReplaceBt(old.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    drop(old);
    assert_eq!(fs::read(dir.join("0")).unwrap(), b"XYab");
    // 片 0 正确，片 1 未跨文件，片 2 长度正确但内容错误。
    fs::write(dir.join("1"), b"cdef").unwrap();
    fs::write(dir.join("2"), b"BAD!").unwrap();
    let mut torrent = Torrent::preview(&raw).unwrap();
    torrent.confirm_preview("33".repeat(32)).unwrap();
    let task = torrent
        .add(
            &f.h,
            vec![f.selected("a", 2), f.selected("b", 8), f.selected("c", 2)],
            false,
        )
        .await
        .unwrap();
    let id = task.id();
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.dir.path().join("b")).unwrap(), b"ab");
    assert!(fs::read(f.dir.path().join("c")).unwrap().is_empty());
    assert_eq!(f.h.snapshot(id).await.unwrap().task.verified, 4);
    let units = f.h.units(id).await.unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(units[0].range, 0..4);
    drop(task);
    let f = Fixture::open(f.close().await).await;
    assert_eq!(f.h.units(id).await.unwrap(), units);
    assert_eq!(f.h.snapshot(id).await.unwrap().task.verified, 4);
    f.close().await;
}

#[tokio::test]
async fn two_targets_of_one_torrent_use_isolated_private_pieces() {
    let raw = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee",
        b"XYab",
        4,
    );
    let root = tempfile::tempdir().unwrap();
    let (h, worker) = EngineHandle::open_trial(
        common::controller(WindowConfig {
            requests: 4,
            task_requests: 2,
            bytes: 256,
            disk_jobs: 2,
            disk_high: 128,
            disk_low: 32,
        }),
        root.path(),
    )
    .await
    .unwrap();
    let f = Fixture {
        dir: root,
        h,
        worker,
    };
    let parts = f.dir.path().join("application/.parts");
    let add = |name: &str, request: &str| {
        let mut torrent = Torrent::preview(&raw).unwrap();
        torrent.confirm_preview(request.repeat(32)).unwrap();
        torrent.add(&f.h, vec![Entry::Skip(2), f.selected(name, 2)], false)
    };
    let first = add("a", "11").await.unwrap();
    let second = add("b", "22").await.unwrap();
    for task in [&first, &second] {
        f.commit_piece(
            task.id(),
            0,
            b"XYab",
            download_kernel::storage::Evidence::BtSha1 {
                piece: Sha1::digest(b"XYab").into(),
            },
        )
        .await;
    }
    assert_eq!(fs::read_dir(&parts).unwrap().count(), 2);
    f.h.submit(Command::Remove(first.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let remaining = fs::read_dir(&parts)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(fs::read(remaining.join("0")).unwrap(), b"XYab");
    assert_eq!(f.h.snapshot(second.id()).await.unwrap().task.verified, 2);
    f.h.submit(Command::Purge(second.id()))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(fs::read_dir(parts).unwrap().count(), 0);
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"ab");
    assert!(!f.dir.path().join("b").exists());
    f.close().await;
}

#[tokio::test]
async fn padding_uses_local_zeroes_and_never_earns_share_credit() {
    let f = Fixture::new().await;
    let data = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed4:attr1:p6:lengthi2eee",
        b"hi\0\0",
        4,
    );
    let t = Torrent::parse(&data)
        .unwrap()
        .add(&f.h, vec![f.selected("a", 2), Entry::Padding(2)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 2));
    send(&mut s, &piece(0, 0, b"hi")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, piece(0, 0, b"hi\0\0"));
    send(&mut s, &request(6, 0, 2, 2)).await;
    assert_eq!(read(&mut s).await, piece(0, 2, b"\0\0"));
    drop(s);
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.uploaded, state.shareable, state.selected_size),
        (2, 2, Some(2))
    );
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 2);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        6
    );
    f.close().await;
}

#[tokio::test]
async fn two_kernel_instances_complete_over_inbound_and_outbound_peer_wire() {
    let a = Fixture::new().await;
    let seed = a.task(b"data", 4).await;
    let (mut s, job) = outbound(&seed).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"data")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();

    let b = Fixture::new().await;
    let download = b.task(b"data", 4).await;
    transfer_between(&seed, &download, &b.h).await;
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), b"data");
    let state = b.h.snapshot(download.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.share),
        (Download::Completed, Share::TargetReached)
    );
    assert_eq!(a.h.snapshot(seed.id()).await.unwrap().task.uploaded, 4);
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn full_cross_file_piece_published_only_after_selection_and_served_across_boundary() {
    let f = Fixture::new().await;
    let raw = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee",
        b"XYab",
        4,
    );
    let task = Torrent::parse(&raw)
        .unwrap()
        .add(&f.h, vec![Entry::Skip(2), f.selected("b", 2)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0x80, 0).await;
    for (offset, data) in [(0, b"XY"), (2, b"ab")] {
        assert_eq!(read(&mut s).await, request(6, 0, offset, 2));
        send(&mut s, &piece(0, offset, data)).await;
    }
    // 还没有可发布片，下载方向完成后连接正常结束。
    job.await.unwrap().unwrap();
    assert_eq!(s.read(&mut [0; 1]).await.unwrap(), 0);
    let side = parts_path(&f, 0);
    assert_eq!(fs::read(&side).unwrap(), b"XYab");
    let change = Command::SelectBt {
        expected: None,
        task: task.id(),
        outputs: vec![Some(f.dir.path().join("a")), Some(f.dir.path().join("b"))],
    };
    f.h.submit(change).await.unwrap().wait().await.unwrap();
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"XY");
    assert_eq!(parts_path(&f, 0), side);
    let (mut s, job) = outbound(&task).await;
    assert_eq!(read(&mut s).await, [5, 0x80]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 1, 2)).await;
    assert_eq!(read(&mut s).await, piece(0, 1, b"Ya"));
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}
