//! 兼容两种尾填充约定，拒绝顺序、目录和真实字节边界不一致的布局。
use super::*;

#[test]
fn directory_prefix_order_empty_files_and_both_tail_conventions_preserve_real_indices() {
    // libtorrent #9183、#7439，BiglyBT b60fdcd。目录分量先于同前缀的文件，空文件保留选择位置。
    for tail in [false, true] {
        for before_pad in [false, true] {
            let mut example = Sample::new(tail);
            if before_pad {
                example.entries.swap(1, 2);
            }
            let info = example.info();
            let meta = example.parse().unwrap();
            assert_eq!(meta.identity().sha1(), Some(Sha1::digest(&info).into()));
            assert!(meta.identity().sha256().is_none());
            assert_eq!(meta.info_hash(), meta.identity().sha1().unwrap());
            let files: Vec<_> = meta.files().iter().filter(|f| !f.padding).collect();
            assert_eq!(files.len(), 3);
            assert!(files.iter().all(|file| !file.padding));
            assert_eq!(files[0].path, ["archive", "clips", "a"]);
            assert_eq!(files[1].path, ["archive", "clips.0"]);
            assert_eq!(files[1].length, 0);
            assert_eq!(files[2].path, ["archive", "clips.zip"]);
        }
    }
}

#[test]
fn only_selected_file_list_must_validate() {
    for variant in 0..9 {
        let mut example = Sample::new(true);
        match variant {
            0 => example.entries.swap(0, 3),
            1 => example.entries[0] = entry(&[b"wrong", b"a"], 3),
            2 => example.entries[2] = entry(&[b"different"], 0),
            3 => {
                example.entries.remove(2);
            }
            4 => {
                example.entries.remove(1);
                example.entries.pop();
            }
            5 => {
                example.entries[0] = entry(&[b"clips", b"a"], 4);
                example.entries[1] = pad(SIZE - 4);
            }
            6 => example.entries.push(entry(&[b"z"], 0)),
            7 => example.entries[1] = entry(&[b".pad", b"32765"], SIZE - 3),
            _ => {
                example.entries[0] = dict(&[
                    (b"length", int(3)),
                    (b"path", list(&[bytes(b"clips"), bytes(b"a")])),
                    (b"path.utf-8", list(&[bytes(b"elsewhere")])),
                ])
            }
        }
        if matches!(variant, 0 | 4 | 8) {
            assert!(example.parse().is_err());
        } else {
            let raw = example.info();
            assert_eq!(
                example
                    .parse()
                    .unwrap_or_else(|e| panic!("variant={variant} {e:?}"))
                    .info_hash(),
                <[u8; 20]>::from(Sha1::digest(raw))
            );
        }
    }
}

#[test]
fn only_tree_selection_requires_complete_piece_layers() {
    let a = [0x41; LEAF];
    let data = [a.as_slice(), b"x"].concat();
    let pieces = [digest(&a), digest(b"x")];
    let root = pair(pieces[0], pieces[1]);
    let info = |name: &[u8]| {
        dict(&[
            (
                b"file tree",
                dict(&[(b"one", file(data.len(), Some(root)))]),
            ),
            (b"length", int(data.len())),
            (b"meta version", int(2)),
            (b"name", bytes(name)),
            (b"piece length", int(LEAF)),
            (
                b"pieces",
                bytes(&[padded_sha1(&a, false), padded_sha1(b"x", false)].concat()),
            ),
        ])
    };
    let layers = dict(&[(&root, bytes(&pieces.concat()))]);
    assert!(Torrent::parse(&metainfo(&info(b"one"), layers.clone())).is_ok());
    let id = download_kernel::bt::InfoHash::Sha256(digest(&info(b"one")));
    for missing in [dict(&[]), dict(&[(&root, bytes(&[0; 64]))])] {
        let raw = metainfo(&info(b"one"), missing);
        assert!(Torrent::parse(&raw).is_ok());
        assert!(Torrent::selected(&raw, id).is_err());
    }
    assert_eq!(
        Torrent::selected(&metainfo(&info(b"one"), layers), id)
            .unwrap()
            .identity(),
        id
    );
}

#[tokio::test]
async fn file_over_32_gib_reopens_with_one_bit_per_piece() {
    // libtorrent #9113、#8012。模拟 64 GiB 的相同片，只写入 4 MiB 的首片再重启。
    let size = 4 * 1024 * 1024;
    let count = 16_384;
    let length = size as u64 * count as u64;
    let block = vec![0x53; LEAF];
    let blocks = size / LEAF;
    let sha1 = padded_sha1(&block.repeat(blocks), false);
    let mut piece_root = digest(&block);
    for _ in 0..blocks.ilog2() {
        piece_root = pair(piece_root, piece_root);
    }
    let mut root = piece_root;
    for _ in 0..14 {
        root = pair(root, root);
    }
    let leaf = dict(&[(
        b"",
        dict(&[
            (b"length", format!("i{length}e").into_bytes()),
            (b"pieces root", bytes(&root)),
        ]),
    )]);
    let info = dict(&[
        (b"file tree", dict(&[(b"x", leaf)])),
        (b"length", format!("i{length}e").into_bytes()),
        (b"meta version", int(2)),
        (b"name", bytes(b"x")),
        (b"piece length", int(size)),
        (b"pieces", bytes(&sha1.repeat(count))),
    ]);
    let layers = dict(&[(&root, bytes(&piece_root.repeat(count)))]);
    let metadata = metainfo(&info, layers);
    let t = Torrent::parse(&metadata).unwrap();
    assert_eq!(t.files()[0].length, 64u64 << 30);
    let f = Fixture::new().await;
    let task = t
        .add(&f.h, vec![f.selected("x", length)], false)
        .await
        .unwrap();
    let (mut s, job) = open(&task).await;
    let mut bits = vec![0; 1 + count / 8];
    bits[0] = 5;
    assert_eq!(read(&mut s).await, bits);
    bits[1] = 0x80;
    send(&mut s, &bits).await;
    assert_eq!(read(&mut s).await, [2]);
    send(&mut s, &[1]).await;
    for i in 0..blocks {
        let offset = (i * LEAF) as u32;
        assert_eq!(read(&mut s).await, request(6, 0, offset, LEAF as u32));
        send(&mut s, &piece(0, offset, &block)).await;
    }
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    let dir = f.close().await;
    assert_eq!(
        fs::metadata(dir.path().join("x")).unwrap().len(),
        size as u64
    );
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    let (rows, bytes): (i64, i64) = db
        .query_row(
            "SELECT COUNT(*),SUM(length(progress)) FROM task_resume WHERE progress IS NOT NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(bytes, 5 + count.div_ceil(8) as i64);
    drop(db);
    let f = Fixture::open(dir).await;
    let restored = Torrent::parse(&metadata)
        .unwrap()
        .add(&f.h, vec![f.selected("x", length)], false)
        .await
        .unwrap();
    assert_eq!(restored.id(), task.id());
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!(
        (state.selected_size, state.recoverable, state.shareable),
        (Some(length), size as u64, size as u64)
    );
    f.h.management().prepare_task(restored.id()).await.unwrap();
    let (mut s, job) = open(&restored).await;
    assert_eq!(read(&mut s).await, bits);
    drop(s);
    job.await.unwrap().unwrap();
    f.close().await;
}
