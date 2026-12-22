use super::*;

#[tokio::test]
async fn sealed_piece_survives_failed_checkpoint_without_overwrite_or_second_download() {
    let dir = Fixture::new().await.close().await;
    // 内核运行期间独占数据库。打开前安装一次性故障，保留触发标记但拒绝首次断点插入。
    rusqlite::Connection::open(dir.path().join("kernel.db"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE injected (hit INTEGER);
         CREATE TRIGGER fail_piece BEFORE INSERT ON units
         WHEN NOT EXISTS (SELECT 1 FROM injected)
         BEGIN INSERT INTO injected VALUES (1);
               SELECT RAISE(FAIL, 'failed unit');
         END;",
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
        assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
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
    assert_eq!(
        fs::read(parts_path(&f)).unwrap(),
        b"\0\0\0\0\0\0\0\x06XYabUV"
    );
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
    let torrent = Torrent::parse(&data).unwrap();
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
    assert_eq!(fs::read(parts_path(&f)).unwrap(), b"\0\0\0\0\0\0\0\x04XYab");
    assert!(!f.dir.path().join("scratch").exists());
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        0
    );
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
    let side = parts_path(&f);
    assert_eq!(fs::read(&side).unwrap(), b"\0\0\0\0\0\0\0\x04XYab");
    let change = Command::SelectBt {
        expected: None,
        task: task.id(),
        outputs: vec![Some(f.dir.path().join("a")), Some(f.dir.path().join("b"))],
    };
    f.h.submit(change).await.unwrap().wait().await.unwrap();
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"XY");
    assert_eq!(parts_path(&f), side);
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
