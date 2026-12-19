//! 手工组装能力与文件控制帧。每次失败后必须释放会话和正文窗口。
use super::*;

async fn finish(j: Job) -> Result<(), Ed2kError> {
    timeout(TIME, j).await.unwrap().unwrap()
}

async fn cancel(mut socket: TcpStream, j: Job) {
    socket.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    finish(j).await.unwrap();
}

#[tokio::test]
async fn info_skips_opaque_tags_without_losing_alignment_or_overriding_local_policy() {
    let f = Fixture::new().await;
    let t = seed(&f, b"abcd").await;
    for compression in [false, true] {
        let (mut s, j) = inbound_with(
            &t,
            Config {
                compression,
                ..config()
            },
        )
        .await;
        let mut body = vec![1, 1, 10, 0, 0, 0];
        for (kind, length) in [(1, 16), (4, 4), (11, 8), (0x11, 1), (0x20, 16)] {
            body.extend([0x80 | kind, 0x70]);
            body.extend(vec![0x23; length]);
        }
        body.extend([0x87, 0x71, 2, 0, 0, 0, 7, 8, 0x8a, 0x72, 1, 0]);
        body.extend([0x89, 0x20, 1, 0x88, 0x23, 3, 0, 0x89, 0x25, 9]);
        s.write_all(&packet(EXT, 1, &body)).await.unwrap();
        let mut expected = vec![1, 1, 1, 0, 0, 0, 3, 1, 0, 0x20];
        expected.extend(u32::from(compression).to_le_bytes());
        assert_eq!(read(&mut s).await, (EXT, 2, expected));
        cancel(s, j).await;
    }
    f.close().await;
}

#[tokio::test]
async fn info_answer_is_not_echoed_and_does_not_consume_a_file_request() {
    let f = Fixture::new().await;
    let root = digest(b"data");
    let t = seed(&f, b"data").await;
    let (mut s, j) = inbound(&t).await;
    let mut frames = packet(EXT, 2, &[1, 1, 0, 0, 0, 0]);
    frames.extend(packet(BASE, 0x51, &root));
    s.write_all(&frames).await.unwrap();
    let mut hashes = root.to_vec();
    hashes.extend([0, 0]); // 未满一片的文件仅由文件哈希校验。
    assert_eq!(read(&mut s).await, (BASE, 0x52, hashes));
    cancel(s, j).await;
    f.close().await;
}

async fn reject_info(bodies: &[&[u8]], reason: Ed2kError) {
    let f = Fixture::new().await;
    let t = seed(&f, b"file").await;
    for body in bodies {
        let (mut s, j) = inbound(&t).await;
        s.write_all(&packet(EXT, 1, body)).await.unwrap();
        assert_eq!(finish(j).await, Err(reason), "{body:?}");
        assert!(t.peers().is_empty());
        churn::assert_drained(&f.h).await;
    }
    f.close().await;
}

#[tokio::test]
async fn info_rejects_version_count_and_unknown_tag_layout() {
    reject_info(
        &[
            &[1, 2, 0, 0, 0, 0],
            &[1, 1, 65, 0, 0, 0],
            &[1, 1, 1, 0, 0, 0, 0xff, 0x70],
        ],
        Ed2kError::Handshake,
    )
    .await;
}

#[tokio::test]
async fn info_rejects_duplicate_or_nonnumeric_capabilities() {
    reject_info(
        &[
            &[1, 1, 2, 0, 0, 0, 0x89, 0x20, 1, 9, 1, 0, 0x20, 0],
            &[1, 1, 1, 0, 0, 0, 0x91, 0x23, b'3'],
        ],
        Ed2kError::Handshake,
    )
    .await;
}

#[tokio::test]
async fn info_rejects_truncation_oversized_blob_and_trailing_payload() {
    reject_info(
        &[
            &[1, 1, 1, 0, 0, 0, 0x88, 0x20, 0],
            &[1, 1, 1, 0, 0, 0, 0x87, 0x70, 255, 255, 255, 255],
            &[1, 1, 0, 0, 0, 0, 0],
        ],
        Ed2kError::Wire,
    )
    .await;
}

#[tokio::test]
async fn extended_filename_request_accepts_optional_count_only_after_the_bitmap() {
    let f = Fixture::new().await;
    let root = digest(b"data");
    let t = seed(&f, b"data").await;
    let (mut s, j) = inbound(&t).await;
    for suffix in [&[0, 0][..], &[1, 0, 1], &[1, 0, 1, 3, 0]] {
        let mut body = root.to_vec();
        body.extend(suffix);
        s.write_all(&packet(BASE, 0x58, &body)).await.unwrap();
        let (tag, op, name) = read(&mut s).await;
        assert_eq!((tag, op), (BASE, 0x59));
        assert_eq!(name[..16], root);
        assert_eq!(
            usize::from(u16::from_le_bytes([name[16], name[17]])),
            name.len() - 18
        );
        assert_eq!(&name[18..], b"file.bin");
    }
    cancel(s, j).await;
    f.close().await;
}

#[tokio::test]
async fn malformed_bitmap_never_authorizes_an_upload() {
    let f = Fixture::new().await;
    let root = digest(b"file");
    let t = seed(&f, b"file").await;
    for suffix in [&[2, 0, 0][..], &[1, 0], &[1, 0, 1, 0], &[0, 0, 0, 0, 0]] {
        let (mut s, j) = inbound(&t).await;
        let mut body = root.to_vec();
        body.extend(suffix);
        s.write_all(&packet(BASE, 0x58, &body)).await.unwrap();
        assert_eq!(finish(j).await, Err(Ed2kError::Wire));
        churn::assert_drained(&f.h).await;
    }
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.uploaded, 0);
    f.close().await;
}

#[tokio::test]
async fn status_rejects_wrong_count_and_does_not_request_hashes_without_useful_parts() {
    let f = Fixture::new().await;
    let root = [3; 16];
    let t = f.add(&url(PART_SIZE + 1, root)).await;
    for (n, error) in [(1u16, Ed2kError::Wire), (2, Ed2kError::Unavailable)] {
        let (mut s, j) = dial(&t).await;
        identify(&mut s, root).await;
        assert_eq!(read(&mut s).await, (BASE, 0x4f, root.to_vec()));
        let mut body = root.to_vec();
        body.extend(n.to_le_bytes());
        body.push(0);
        s.write_all(&packet(BASE, 0x50, &body)).await.unwrap();
        assert_eq!(finish(j).await, Err(error));
        churn::assert_drained(&f.h).await;
    }
    f.close().await;
}

#[tokio::test]
async fn lost_upload_slot_discards_partial_work_and_requeues_without_leaking_window() {
    let f = Fixture::new().await;
    let root = digest(b"data");
    let t = f.small(b"data").await;
    let (mut s, j) = start(&t, root).await;
    assert_eq!(read(&mut s).await.1, 0x47);
    let mut partial = response(root, 0, b"da");
    partial.extend(packet(BASE, 0x57, &[]));
    partial.extend(packet(BASE, 0x5c, &7u32.to_le_bytes()));
    s.write_all(&partial).await.unwrap();
    timeout(TIME, async {
        while !t.queue_positions().iter().any(|q| q.rank == Some(7)) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.window_usage().requests, 0);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.recoverable, 0);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x47, ranges(root, 0, 4)));
    s.write_all(&response(root, 0, b"data")).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    finish(j).await.unwrap();
    assert_eq!(f.bytes(), b"data");
    f.close().await;
}

#[tokio::test]
async fn no_file_or_end_removes_existing_queue_entry() {
    let f = Fixture::new().await;
    let root = digest(b"file");
    let t = f.small(b"file").await;
    for code in [0x48, 0x49] {
        let (mut s, j) = dial(&t).await;
        identify(&mut s, root).await;
        assert_eq!(read(&mut s).await.1, 0x54);
        let mut reply = packet(BASE, 0x5c, &5u32.to_le_bytes());
        reply.extend(packet(BASE, code, &root));
        s.write_all(&reply).await.unwrap();
        assert_eq!(finish(j).await, Err(Ed2kError::Unavailable));
        assert!(t.queue_positions().is_empty());
    }
    f.close().await;
}

#[tokio::test]
async fn out_of_order_accept_is_not_a_transfer_grant() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let (mut s, j) = dial(&t).await;
    assert_eq!(read(&mut s).await.1, 0x58);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(finish(j).await, Err(Ed2kError::Wire));
    churn::assert_drained(&f.h).await;
    f.close().await;
}
