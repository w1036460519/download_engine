//! 两种协议的摘要必须同时通过，断点提交后才能对任一网络发布。
use super::*;

#[tokio::test]
async fn one_matching_hash_never_publishes_even_when_the_peer_declines_proofs() {
    // libtorrent #7358。交叉验证两种来源和两种单侧失败，不能因来源协议而省略校验。
    for swarm in [Swarm::V1, Swarm::V2] {
        for bad_v1 in [true, false] {
            let f = Fixture::new().await;
            let mut sample = Sample::new(true);
            if bad_v1 {
                sample.hashes[1][0] ^= 1;
            } else {
                sample.root[0] ^= 1;
            }
            let task = sample.add(&f).await;
            let (mut s, job) = open(&task, swarm, swarm).await;
            start(&mut s, 0x40, 0).await;
            if swarm == Swarm::V2 {
                assert_eq!(read(&mut s).await, sample.proof(21));
                send(&mut s, &sample.proof(23)).await;
            }
            sample.second(&mut s, false).await;
            assert_eq!(job.await.unwrap(), Err(BtError::HashConflict(1)));
            assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
            let state = f.h.snapshot(task.id()).await.unwrap().task;
            assert_eq!(
                (state.shareable, state.recoverable, state.verified),
                (0, 0, 0)
            );
            assert_ne!(state.download, Download::Completed);
            assert!(f.h.units(task.id()).await.unwrap().is_empty());
            f.close().await;
        }
    }
}

#[tokio::test]
async fn offline_first_upload_checks_both_hybrid_digests_even_for_a_partial_task() {
    let sample = Sample::new(true);
    for corrupt_v1 in [true, false] {
        let f = Fixture::new().await;
        let id = sample.add(&f).await.id();
        f.commit_piece(
            id,
            0,
            b"abc",
            Evidence::BtHybridPiece {
                piece: sample.hashes[0],
                root: digest(b"abc"),
                height: 0,
                padding: (SIZE - 3) as u32,
            },
        )
        .await;
        let mut unit = f.h.units(id).await.unwrap().remove(0);
        let Evidence::BtHybridPiece { piece, root, .. } = &mut unit.evidence else {
            panic!("缺少混合证据");
        };
        if corrupt_v1 {
            piece[0] ^= 1;
        } else {
            root[0] ^= 1;
        }
        let dir = f.close().await;
        replace_unit(&dir, &unit);
        let f = Fixture::open(dir).await;
        assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 3);
        f.reject_stale_upload(id, 0).await;
        assert!(f.h.units(id).await.unwrap().is_empty());
        assert_eq!(sample.add(&f).await.id(), id);
        assert_eq!(f.h.network().usage().recent_dials, 0);
        f.close().await;
    }
}

#[tokio::test]
async fn first_upload_rechecks_each_independent_digest_and_revokes_only_the_failed_piece() {
    for corrupt_v1 in [true, false] {
        let f = Fixture::new().await;
        let sample = Sample::new(true);
        let t = sample.seed(&f).await;
        let mut units = f.h.units(t.id()).await.unwrap();
        assert_eq!(units.len(), 2);
        assert_eq!(units[0].range, 0..3);
        assert_eq!(
            units[0].evidence,
            Evidence::BtHybridPiece {
                piece: sample.hashes[0],
                root: digest(b"abc"),
                height: 0,
                padding: (SIZE - 3) as u32
            }
        );
        let mut second = units.remove(1);
        assert_eq!(second.range, SIZE as u64..(SIZE + sample.data.len()) as u64);
        assert_eq!(second.sha256, digest(&sample.data));
        let Evidence::BtHybridPiece {
            piece,
            root,
            padding,
            height,
        } = &mut second.evidence
        else {
            panic!("未写入双重证据");
        };
        assert_eq!(
            (*piece, *root, *padding, *height),
            (
                sample.hashes[1],
                sample.root,
                (SIZE - sample.data.len()) as u32,
                1
            )
        );
        if corrupt_v1 {
            piece[0] ^= 1;
        } else {
            root[0] ^= 1;
        }
        let dir = f.close().await;
        replace_unit(&dir, &second);
        let f = Fixture::open(dir).await;
        // 跳过协议重绑，直接检查磁盘层也不会向上传方交付单侧证据损坏的内容。
        assert_eq!(
            f.h.snapshot(t.id()).await.unwrap().task.recoverable,
            3 + sample.data.len() as u64
        );
        f.reject_stale_upload(t.id(), SIZE as u64).await;
        let recovered = sample.add(&f).await;
        assert_eq!(recovered.id(), t.id());
        let state = f.h.snapshot(t.id()).await.unwrap().task;
        assert_eq!((state.shareable, state.recoverable), (3, 3));
        assert_ne!(state.download, Download::Completed);
        let (mut s, job) = open(&recovered, Swarm::V2, Swarm::V2).await;
        start(&mut s, 0xc0, 0x80).await;
        sample.second(&mut s, true).await;
        assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
        assert_eq!(read(&mut s).await, [3]);
        drop(s);
        job.await.unwrap().unwrap();
        assert_eq!(
            f.h.snapshot(t.id()).await.unwrap().task.download,
            Download::Completed
        );
        f.close().await;
    }
}

#[tokio::test]
async fn pause_then_reopen_via_another_swarm_keeps_selection_and_no_unverified_data() {
    let sample = Sample::new(false);
    let f = Fixture::new().await;
    let mut t = sample.add(&f).await;
    let (mut s, job) = open(&t, Swarm::V1, Swarm::V1).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 3));
    send(&mut s, &piece(0, 0, b"abc")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, LEAF as u32));
    send(&mut s, &piece(1, 0, &sample.data[..LEAF])).await;
    assert_eq!(read(&mut s).await, request(6, 1, LEAF as u32, 3));
    let id = t.id();
    let op = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    timeout(TIME, op.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    let f = Fixture::open(f.close().await).await;
    t = sample.add(&f).await;
    assert_eq!(t.id(), id);
    let state = f.h.snapshot(id).await.unwrap().task;
    assert!(state.paused);
    assert_eq!((state.written, state.shareable), (3, 3));
    f.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(id).await.unwrap();
    let (mut s, job) = open(&t, Swarm::V1, Swarm::V2).await;
    start(&mut s, 0xc0, 0x80).await;
    sample.second(&mut s, true).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("two")).unwrap(), sample.data);
    f.close().await;
}

#[tokio::test]
async fn single_version_records_never_restore_hybrid_permissions_before_rebinding() {
    let f = Fixture::new().await;
    let sample = Sample::new(false);
    let task = sample.add(&f).await;
    f.commit_piece(
        task.id(),
        0,
        b"abc",
        Evidence::BtHybridPiece {
            piece: sample.hashes[0],
            root: digest(b"abc"),
            height: 0,
            padding: (SIZE - 3) as u32,
        },
    )
    .await;
    f.commit_piece(
        task.id(),
        SIZE as u64,
        &sample.data,
        Evidence::BtHybridPiece {
            piece: sample.hashes[1],
            root: sample.root,
            height: 1,
            padding: 0,
        },
    )
    .await;
    f.h.complete(&f.h.download_ready(task.id()).await.unwrap())
        .await
        .unwrap();
    let mut units = f.h.units(task.id()).await.unwrap();
    let dir = f.close().await;
    // 两条记录各自都能通过对应版本的校验，但已丢失另一种证据。
    units[0].evidence = Evidence::BtV2Piece {
        root: digest(b"abc"),
        height: 0,
    };
    units[1].evidence = Evidence::BtV1 {
        piece: sample.hashes[1],
    };
    for unit in &units {
        replace_unit(&dir, unit);
    }
    let f = Fixture::open(dir).await;
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!(
        (state.shareable, state.recoverable, state.verified),
        (0, 0, 0)
    );
    assert_ne!(state.download, Download::Completed);
    // 调度前重绑只能看到已接纳的断点，数据库中的单侧证据留到调度时清理。
    assert!(f.h.units(task.id()).await.unwrap().is_empty());
    assert_eq!(sample.add(&f).await.id(), task.id());
    f.h.management().prepare_task(task.id()).await.unwrap();
    assert!(f.h.units(task.id()).await.unwrap().is_empty());
    assert_eq!(sample.add(&f).await.id(), task.id());
    f.close().await;
}

#[tokio::test]
async fn selection_ignores_padding_but_preserves_the_empty_file_slot() {
    let f = Fixture::new().await;
    let sample = Sample::new(true);
    let t = sample
        .parse()
        .unwrap()
        .add(
            &f.h,
            vec![
                Entry::Skip(3),
                f.selected("empty", 0),
                f.selected("selected", sample.data.len() as u64),
            ],
            false,
        )
        .await
        .unwrap();
    let (mut s, job) = open(&t, Swarm::V1, Swarm::V1).await;
    start(&mut s, 0xc0, 0).await;
    sample.second(&mut s, false).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.selected_size, state.recoverable),
        (
            Download::Completed,
            Some(sample.data.len() as u64),
            sample.data.len() as u64
        )
    );
    assert_eq!(fs::metadata(f.dir.path().join("empty")).unwrap().len(), 0);
    assert!(!f.dir.path().join("hidden").exists());
    assert_eq!(
        fs::read(f.dir.path().join("selected")).unwrap(),
        sample.data
    );
    let (mut s, job) = open(&t, Swarm::V2, Swarm::V2).await;
    assert_eq!(read(&mut s).await, [5, 0x40]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 3)).await;
    assert_eq!(read(&mut s).await, request(16, 0, 0, 3));
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}
