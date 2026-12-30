//! 对端的哈希请求、错误证明和回退验证。
use super::*;

#[tokio::test]
async fn wrong_sibling_wrong_reply_or_unrequested_proof_never_opens_a_body_window() {
    let sample = Sample::new();
    for case in 0..5 {
        let f = Fixture::new().await;
        let task = sample.add(&f).await;
        let (mut s, job) = outbound(&task).await;
        let mut response = sample.response(0);
        if case != 4 {
            start(&mut s, 0xe0, 0).await;
            assert_eq!(read(&mut s).await, sample.query(21, 0));
        } else {
            assert_eq!(read(&mut s).await, [5, 0]);
        }
        let expected = match case {
            0 => {
                *response.last_mut().unwrap() ^= 1;
                BtError::Proof
            }
            1 => {
                response = sample.response(1);
                BtError::Wire
            }
            2 => {
                response.truncate(response.len() - 32);
                BtError::Wire
            }
            3 => {
                response = sample.query(23, 2);
                BtError::Wire
            }
            _ => BtError::Wire,
        };
        send(&mut s, &response).await;
        assert_eq!(job.await.unwrap(), Err(expected));
        assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.written, 0);
        assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
        f.close().await;
    }
}

#[tokio::test]
async fn bad_data_is_rejected_with_or_without_an_optional_leaf_proof() {
    let sample = Sample::new();
    for decline in [false, true] {
        let f = Fixture::new().await;
        let t = sample.add(&f).await;
        let (mut s, job) = outbound(&t).await;
        start(&mut s, 0xe0, 0).await;
        assert_eq!(read(&mut s).await, sample.query(21, 0));
        let reply = if decline {
            sample.query(23, 0)
        } else {
            sample.response(0)
        };
        send(&mut s, &reply).await;
        assert_eq!(read(&mut s).await, request(6, 0, 0, LEAF as u32));
        // 首块错误时仍须等整片收齐后校验。
        send(&mut s, &piece(0, 0, &vec![0; LEAF])).await;
        assert_eq!(read(&mut s).await, request(6, 0, LEAF as u32, LEAF as u32));
        timeout(TIME, async {
            while f.h.window_usage().bytes != LEAF {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let state = f.h.snapshot(t.id()).await.unwrap().task;
        assert_eq!(state.written, LEAF as u64);
        assert_eq!(
            (state.verified, state.recoverable, state.shareable),
            (0, 0, 0)
        );
        send(&mut s, &piece(0, LEAF as u32, &sample.data[LEAF..SIZE])).await;
        assert_eq!(job.await.unwrap(), Err(BtError::Integrity(0)));
        let state = f.h.snapshot(t.id()).await.unwrap().task;
        assert_eq!(
            (state.written, state.recoverable, state.shareable),
            (0, 0, 0)
        );
        assert!(f.h.units(t.id()).await.unwrap().is_empty());
        f.close().await;
    }
}

#[tokio::test]
async fn handoff_restarts_both_leaves_only_on_invalid_piece() {
    let sample = Sample::new();
    let head = request(6, 0, 0, LEAF as u32);
    let tail = request(6, 0, LEAF as u32, LEAF as u32);
    for corrupt in [false, true] {
        let f = Fixture::new().await;
        let task = sample.add(&f).await;
        let (mut first, job) = outbound(&task).await;
        start(&mut first, 0x80, 0).await;
        assert_eq!(read(&mut first).await, sample.query(21, 0));
        send(&mut first, &sample.response(0)).await;
        assert_eq!(read(&mut first).await, head);
        let mut bytes = sample.data[..LEAF].to_vec();
        if corrupt {
            bytes[0] ^= 1;
        }
        send(&mut first, &piece(0, 0, &bytes)).await;
        assert_eq!(read(&mut first).await, tail);
        first.shutdown().await.unwrap();
        assert_eq!(
            job.await.unwrap(),
            Err(BtError::Io(io::ErrorKind::UnexpectedEof))
        );
        assert_eq!(f.h.window_usage().bytes, 0);
        assert!(f.h.units(task.id()).await.unwrap().is_empty());

        // 新连接独立获取证明，第一次只补缺失的尾块。
        let (mut next, job) = outbound(&task).await;
        start(&mut next, 0x80, 0).await;
        assert_eq!(read(&mut next).await, sample.query(21, 0));
        send(&mut next, &sample.response(0)).await;
        assert_eq!(read(&mut next).await, tail);
        send(&mut next, &piece(0, LEAF as u32, &sample.data[LEAF..SIZE])).await;
        let (mut next, job) = if corrupt {
            assert_eq!(job.await.unwrap(), Err(BtError::Integrity(0)));
            assert!(f.h.units(task.id()).await.unwrap().is_empty());
            let (mut next, job) = outbound(&task).await;
            start(&mut next, 0x80, 0).await;
            assert_eq!(read(&mut next).await, sample.query(21, 0));
            send(&mut next, &sample.response(0)).await;
            assert_eq!(read(&mut next).await, head);
            send(&mut next, &piece(0, 0, &sample.data[..LEAF])).await;
            assert_eq!(read(&mut next).await, tail);
            send(&mut next, &piece(0, LEAF as u32, &sample.data[LEAF..SIZE])).await;
            (next, job)
        } else {
            (next, job)
        };
        assert_eq!(read(&mut next).await, [4, 0, 0, 0, 0]);
        assert_eq!(read(&mut next).await, [3]);
        drop(next);
        job.await.unwrap().unwrap();
        let units = f.h.units(task.id()).await.unwrap();
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].range, 0..SIZE as u64);
        assert_eq!(
            fs::read(f.dir.path().join("out")).unwrap(),
            sample.data[..SIZE]
        );
        f.close().await;
    }
}

#[tokio::test]
async fn malformed_out_of_range_and_unknown_hash_requests_get_correlated_rejections() {
    let sample = Sample::new();
    let f = Fixture::new().await;
    let t = sample.complete(&f).await;
    let (mut s, job) = outbound(&t).await;
    assert_eq!(read(&mut s).await, [5, 0xe0]);
    for fields in [
        [0, 0, 0, 0],
        [0, 0, 1, 0],
        [0, 1, 2, 0],
        [0, 0, 3, 1],
        [0, 0, 1024, 0],
        [0, 8, 2, 1],
        [0, 0, 2, 3],
        [2, 0, 2, 0],
        [u32::MAX; 4],
    ] {
        send(&mut s, &message(21, sample.root, fields, &[])).await;
        assert_eq!(read(&mut s).await, message(23, sample.root, fields, &[]));
    }
    send(&mut s, &message(21, [9; 32], [0, 0, 2, 2], &[])).await;
    assert_eq!(read(&mut s).await, message(23, [9; 32], [0, 0, 2, 2], &[]));
    send(&mut s, &sample.query(21, 0)).await;
    assert_eq!(read(&mut s).await, sample.response(0));
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}

fn root_of(nodes: &[Hash]) -> Hash {
    if nodes.len() == 1 {
        return nodes[0];
    }
    let (left, right) = nodes.split_at(nodes.len() / 2);
    pair(root_of(left), root_of(right))
}

#[tokio::test]
async fn a_large_single_piece_uses_two_proof_groups_and_omits_internal_siblings() {
    // 513 个叶块，后 511 个摘要为虚拟零。文件仅一片，种子无片层条目。
    let f = Fixture::new().await;
    let chunk = vec![0x5a; LEAF];
    let mut left = vec![digest(&chunk); 512];
    let mut right = vec![[0; 32]; 512];
    right[0] = digest(b"z");
    let a = root_of(&left);
    let b = root_of(&right);
    let root = pair(a, b);
    let size = 1024 * LEAF;
    let length = 512 * LEAF + 1;
    let raw = torrent(dict(&[(b"x", file(length, Some(root)))]), size, dict(&[]));
    let task = Torrent::parse(&raw)
        .unwrap()
        .add(&f.h, vec![f.selected("out", length as u64)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0x80, 0).await;
    left.push(b);
    right.push(a);
    for (idx, hashes) in [(0, &left), (512, &right)] {
        let fields = [0, idx, 512, 9];
        assert_eq!(read(&mut s).await, message(21, root, fields, &[]));
        send(&mut s, &message(22, root, fields, hashes)).await;
        for i in idx..(idx + 512).min(513) {
            let offset = i * LEAF as u32;
            let data: &[u8] = if i == 512 { b"z" } else { &chunk };
            assert_eq!(read(&mut s).await, request(6, 0, offset, data.len() as u32));
            send(&mut s, &piece(0, offset, data)).await;
        }
    }
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    for (idx, hashes) in [(512, &right), (0, &left)] {
        let fields = [0, idx, 512, 9];
        send(&mut s, &message(21, root, fields, &[])).await;
        assert_eq!(read(&mut s).await, message(22, root, fields, hashes));
    }
    drop(s);
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!((state.shareable, state.uploaded), (length as u64, 0));
    f.close().await;
}

#[tokio::test]
async fn choke_then_reject_releases_the_correct_window_and_new_have_retries() {
    let f = Fixture::new().await;
    let bytes = torrent(
        dict(&[(b"x", file(1, Some(digest(b"z"))))]),
        LEAF,
        dict(&[]),
    );
    let task = Torrent::parse(&bytes)
        .unwrap()
        .add(&f.h, vec![f.selected("x", 1)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 1));
    send(&mut s, &[0]).await;
    send(&mut s, &request(16, 0, 0, 1)).await;
    assert_eq!(read(&mut s).await, [3]);
    assert_eq!(f.h.window_usage().bytes, 0);
    send(&mut s, &[4, 0, 0, 0, 0]).await;
    assert_eq!(read(&mut s).await, [2]);
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 1));
    send(&mut s, &piece(0, 0, b"z")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}
