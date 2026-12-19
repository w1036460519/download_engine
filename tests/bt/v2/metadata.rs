//! 种子和文件选择的边界条件。
use super::*;

#[test]
fn full_info_identity_and_canonical_piece_layers_are_required() {
    let sample = Sample::new();
    let raw = sample.metainfo();
    let marker = b"12:piece layers";
    let end = raw.windows(marker.len()).position(|x| x == marker).unwrap();
    let expected = digest(&raw[7..end]);
    let meta = Torrent::parse(&raw).unwrap();
    assert_eq!(meta.info_hash_v2(), Some(expected));
    assert_eq!(meta.info_hash(), expected[..20]);
    assert_eq!(meta.files()[0].path, ["x"]);
    assert_eq!(meta.piece_length(), SIZE as u32);
    assert_eq!(
        Torrent::parse(&single(b"old", 3)).unwrap().info_hash_v2(),
        None
    );
    let mut no_layer = raw[..end].to_vec();
    no_layer.push(b'e');
    assert!(Torrent::parse(&no_layer).is_err());
    let tree = dict(&[(b"x", file(sample.data.len(), Some(sample.root)))]);
    for nodes in [
        sample.pieces[..2].concat(),
        sample.pieces.concat(),
        vec![1; 95],
        vec![1; 96],
    ] {
        let bad = torrent(tree.clone(), SIZE, dict(&[(&sample.root, bytes(&nodes))]));
        assert_eq!(Torrent::parse(&bad).unwrap_err(), BtError::Metainfo);
    }
    assert!(Torrent::parse(&torrent(tree, SIZE, dict(&[]))).is_err());
    let info = dict(&[
        (b"file tree", dict(&[])),
        (b"length", int(1)),
        (b"meta version", int(2)),
        (b"piece length", int(SIZE)),
        (b"pieces", bytes(&[0; 20])),
    ]);
    assert_eq!(
        Torrent::parse(&dict(&[(b"info", info), (b"piece layers", dict(&[]))])).unwrap_err(),
        BtError::Metainfo
    );
}

#[test]
fn rejects_invalid_v2_trees_lengths_roots_and_symlinks() {
    let root = digest(b"x");
    let valid = file(1, Some(root));
    for tree in [
        dict(&[]),
        valid.clone(),
        dict(&[(b"..", valid.clone())]),
        dict(&[(b"a/b", valid.clone())]),
        dict(&[(b"x", file(1, None))]),
        dict(&[(b"x", file(0, Some(root)))]),
        dict(&[(b"x", file(1, Some([0; 32])))]),
        dict(&[(
            b"x",
            dict(&[(b"", dict(&[(b"length", int(0))])), (b"z", valid.clone())]),
        )]),
        dict(&[(
            b"x",
            dict(&[(b"", dict(&[(b"attr", bytes(b"l")), (b"length", int(0))]))]),
        )]),
        dict(&[(
            b"x",
            dict(&[(
                b"",
                dict(&[(b"length", int(1)), (b"pieces root", bytes(&root[..31]))]),
            )]),
        )]),
    ] {
        assert!(Torrent::parse(&torrent(tree, SIZE, dict(&[]))).is_err());
    }
    let tree = dict(&[(b"x", valid)]);
    for size in [0, 8192, 16385, 49152] {
        assert!(Torrent::parse(&torrent(tree.clone(), size, dict(&[]))).is_err());
    }
    assert!(Torrent::parse(&torrent(tree, SIZE, dict(&[(&root, bytes(&root))]))).is_err());
}
#[tokio::test]
async fn selection_skips_private_files_and_gaps_even_when_roots_repeat() {
    let f = Fixture::new().await;
    let leaf = file(3, Some(digest(b"abc")));
    let tree = dict(&[
        (b"a", leaf.clone()),
        (b"b", file(0, None)),
        (b"c", dict(&[(b"inner", leaf)])),
        (b"d", file(1, Some(digest(b"d")))),
    ]);
    let raw = torrent(tree, SIZE, dict(&[]));
    let meta = Torrent::parse(&raw).unwrap();
    assert_eq!(meta.files().len(), 4);
    assert_eq!(meta.files()[2].path, ["c", "inner"]);
    let private = |name: &str, length| Entry::Private {
        path: f.dir.path().join(name),
        length,
    };
    let t = meta
        .add(
            &f.h,
            vec![
                private("hidden", 3),
                private("empty", 0),
                f.selected("out", 3),
                private("other", 1),
            ],
            false,
        )
        .await
        .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xe0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 1, 0, 3));
    send(&mut s, &piece(1, 0, b"abc")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 3)).await;
    assert_eq!(read(&mut s).await, request(16, 0, 0, 3));
    send(&mut s, &request(6, 1, 0, 3)).await;
    assert_eq!(read(&mut s).await, piece(1, 0, b"abc"));
    drop(s);
    job.await.unwrap().unwrap();
    let snapshot = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (
            snapshot.download,
            snapshot.selected_size,
            snapshot.written,
            snapshot.recoverable,
            snapshot.shareable,
            snapshot.uploaded
        ),
        (Download::Completed, Some(3), 3, 3, 3, 3)
    );
    assert_eq!(f.h.units(t.id()).await.unwrap()[0].range, 32768..32771);
    for name in ["hidden", "empty", "other"] {
        assert_eq!(fs::metadata(f.dir.path().join(name)).unwrap().len(), 0);
    }
    f.close().await;
}
