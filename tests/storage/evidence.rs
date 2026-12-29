//! 独立调用存储 API，检查协议驱动传入的证据、区间和文件归属。
use super::*;

async fn prepared(f: &Store, h: &EngineHandle, key: &str) -> (TaskId, Lease) {
    let id = create(
        h,
        add(Bt, key, Layout::Files(vec![f.selected("out", 8, true)])),
    )
    .await;
    let lease = h.download_ready(id).await.unwrap();
    write(h, &lease, 0, b"abcdefgh").await.unwrap();
    (id, lease)
}

#[tokio::test]
async fn pending_magnet_cannot_be_registered_as_a_ready_file() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let name = format!("magnet:{}", "11".repeat(32));
    assert_eq!(
        apply(
            &h,
            add(Bt, &name, Layout::Files(vec![f.selected("out", 8, true)]))
        )
        .await,
        Err(Error::InvalidInput)
    );
    let cmd = Command::Add {
        key: TaskKey {
            protocol: Bt,
            fingerprint: name,
            destination: "out".into(),
        },
        size: 8,
        paused: false,
    };
    assert_eq!(apply(&h, cmd).await, Err(Error::InvalidInput));
    assert!(h.task_ids().await.unwrap().is_empty() && !f.path("out").exists());
    close(h, w).await;
}

#[tokio::test]
async fn v2_identity_cannot_downgrade_to_single_hash_or_oversize_a_merkle_proof() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let key = format!("bt2:{}", "01".repeat(32));
    let (id, d) = prepared(&f, &h, &key).await;
    let mut piece = v1(0, b"abcdefgh");
    let root = Sha256::digest(b"abcdefgh").into();
    assert_eq!(
        h.verify_unit(&d, piece.clone()).await,
        Err(Error::NotVerified)
    );
    piece.evidence = Evidence::BtMerkle { root };
    assert_eq!(
        h.verify_unit(&d, piece.clone()).await,
        Err(Error::NotVerified)
    );
    piece.evidence = Evidence::BtMerklePiece {
        root,
        height: u32::MAX,
    };
    assert_eq!(
        h.verify_unit(&d, piece.clone()).await,
        Err(Error::InvalidInput)
    );
    assert!(h.units(id).await.unwrap().is_empty());
    piece.evidence = Evidence::BtMerklePiece { root, height: 0 };
    h.verify_unit(&d, piece).await.unwrap();
    assert_eq!(h.snapshot(id).await.unwrap().task.shareable, 8);
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn hybrid_excessive_padding_is_rejected_before_publishing_either_hash() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let key = format!("bt-hybrid:{}", "02".repeat(32));
    let (id, d) = prepared(&f, &h, &key).await;
    let mut unit = v1(0, b"abcdefgh");
    let Evidence::BtSha1 { piece } = unit.evidence else {
        unreachable!()
    };
    for (padding, result) in [
        (u32::MAX, Err(Error::InvalidInput)),
        (1, Err(Error::HashConflict)),
        (0, Ok(())),
    ] {
        assert!(h.units(id).await.unwrap().is_empty());
        unit.evidence = Evidence::BtHybridPiece {
            piece,
            root: Sha256::digest(b"abcdefgh").into(),
            height: 0,
            padding,
        };
        assert_eq!(h.verify_unit(&d, unit.clone()).await, result);
    }
    assert_eq!(h.units(id).await.unwrap(), vec![unit]);
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn v2_and_hybrid_restore_committed_pieces_without_rechecking_them_on_upload() {
    for prefix in ["bt2", "bt-hybrid"] {
        let f = Store::new();
        let (h, w) = f.open().await;
        let key = format!("{prefix}:{}", "01".repeat(32));
        let (id, d) = prepared(&f, &h, &key).await;
        let mut unit = v1(0, b"abcdefgh");
        unit.evidence = if prefix == "bt2" {
            Evidence::BtMerklePiece {
                root: Sha256::digest(b"abcdefgh").into(),
                height: 0,
            }
        } else {
            Evidence::BtHybridPiece {
                piece: sha1::Sha1::digest(b"abcdefgh").into(),
                root: Sha256::digest(b"abcdefgh").into(),
                height: 0,
                padding: 0,
            }
        };
        h.verify_unit(&d, unit.clone()).await.unwrap();
        h.complete(&d).await.unwrap();
        drop(d);
        close(h, w).await;
        write_with_changed_mtime(&f.path("out"), b"abcdefgX");
        let (h, w) = f.open().await;
        assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 8);
        assert_buffer(buffer(&h, id, 0..1).await, b"a").await;
        assert_eq!(h.units(id).await.unwrap(), vec![unit]);
        close(h, w).await;
    }
}

#[tokio::test]
async fn duplicate_piece_is_idempotent_but_overlap_and_switching_proof_family_are_not() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let (id, d) = prepared(&f, &h, "file").await;
    let first = v1(0, b"abcd");
    for _ in 0..2 {
        h.verify_unit(&d, first.clone()).await.unwrap();
    }
    assert_eq!(
        h.verify_unit(&d, v1(3, b"defgh")).await,
        Err(Error::Conflict)
    );
    let mut tail = v1(4, b"efgh");
    tail.evidence = Evidence::BtMerklePiece {
        root: Sha256::digest(b"efgh").into(),
        height: 0,
    };
    assert_eq!(h.verify_unit(&d, tail).await, Err(Error::Conflict));
    assert_eq!(h.units(id).await.unwrap(), vec![first]);
    h.verify_unit(&d, v1(4, b"efgh")).await.unwrap();
    h.complete(&d).await.unwrap();
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn foreign_or_out_of_bounds_unit_never_reaches_the_recovery_table() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let (id, d) = prepared(&f, &h, "file").await;
    let mut wrong = v1(0, b"abcdefgh");
    wrong.evidence = Evidence::Ed2k { part: [1; 16] };
    for unit in [wrong, v1(2, b""), v1(7, b"hi")] {
        assert_eq!(h.verify_unit(&d, unit).await, Err(Error::InvalidInput));
    }
    assert_eq!(h.snapshot(id).await.unwrap().task.verified, 0);
    assert!(h.units(id).await.unwrap().is_empty());
    drop(d);
    close(h, w).await;
}

#[tokio::test]
async fn private_only_piece_cannot_become_shareable_by_submitting_matching_bytes() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = create(
        &h,
        add(
            Bt,
            "parts",
            Layout::Files(vec![
                f.selected("out", 4, true),
                Entry::Private {
                    path: f.path("tail"),
                    length: 4,
                },
            ]),
        ),
    )
    .await;
    let d = h.download_ready(id).await.unwrap();
    write(&h, &d, 0, b"abcdefgh").await.unwrap();
    assert_eq!(
        h.verify_unit(&d, v1(4, b"efgh")).await,
        Err(Error::InvalidInput)
    );
    h.verify_unit(&d, v1(0, b"abcdefgh")).await.unwrap();
    // 只计入选中的四字节，整片跨越私有文件，不能授权任一子区间。
    let state = h.snapshot(id).await.unwrap().task;
    assert_eq!((state.verified, state.shareable), (4, 0));
    assert_eq!(
        h.upload_ready(id, 0..4).await.err(),
        Some(Error::NotVerified)
    );
    assert_eq!(
        h.upload_ready(id, 3..5).await.err(),
        Some(Error::NotVerified)
    );
    drop(d);
    close(h, w).await;
}
