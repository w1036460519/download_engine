use super::*;

#[test]
fn hash_covers_original_dictionary_including_unknown_binary_fields() {
    let mut bytes = single(b"abc", 2);
    bytes.truncate(bytes.len() - 2);
    bytes.extend(b"1:zli-1e2:\0\xffeee");
    let torrent = Torrent::parse(&bytes).unwrap();
    let expected: [u8; 20] = Sha1::digest(&bytes[7..bytes.len() - 1]).into();
    assert_eq!(torrent.info_hash(), expected);
    assert_eq!(torrent.piece_length(), 2);
    assert_eq!(torrent.files()[0].path, vec!["x"]);
    assert!(!torrent.is_private());
}

#[test]
fn canonical_bencode_length_depth_and_raw_dictionary_order_are_mandatory() {
    let valid = single(b"abcd", 4);
    for i in 0..valid.len() {
        assert!(Torrent::parse(&valid[..i]).is_err());
    }
    for bad in [
        "6:lengthi04e",
        "6:lengthi-0e",
        "6:lengthi-1e",
        "6:lengthi9223372036854775808e",
        "6:lengthi4e6:lengthi4e",
        "6:lengthi4e1:ai3e",
        "06:lengthi4e",
        "6:lengthi0e",
        "6:lengthi5e",
        "5:filesle6:lengthi4e",
    ] {
        assert_eq!(
            Torrent::parse(&metainfo(bad, b"abcd", 4)).unwrap_err(),
            BtError::Metainfo,
            "{bad}"
        );
    }
    let mut garbage = valid;
    garbage.push(b'e');
    assert!(Torrent::parse(&garbage).is_err());
    let nested = format!("1:a{}{}6:lengthi4e", "l".repeat(60), "e".repeat(60));
    assert!(Torrent::parse(&metainfo(&nested, b"abcd", 4)).is_err());
    assert!(Torrent::parse(b"d4:info18446744073709551615:").is_err());
    assert_eq!(
        Torrent::parse(b"d4:infod12:meta versioni2eee").unwrap_err(),
        BtError::Unsupported
    );
}

#[test]
fn path_components_symlinks_and_prefix_collisions_are_rejected() {
    for name in ["", ".", "..", "a/b", "a\\b", "C:", "\0", "a\n"] {
        let fields = format!("5:filesld6:lengthi1e4:pathl{}:{name}eee", name.len());
        assert!(Torrent::parse(&metainfo(&fields, b"a", 1)).is_err());
    }
    for fields in [
        "5:filesld6:lengthi1e4:pathl1:aee d6:lengthi1e4:pathl1:aeee",
        "5:filesld6:lengthi1e4:pathl1:aee d6:lengthi1e4:pathl1:a1:beee",
        "5:filesld4:attr1:l6:lengthi2e4:pathl1:aeee",
    ] {
        assert!(Torrent::parse(&metainfo(&fields.replace(' ', ""), b"ab", 2)).is_err());
    }
}

#[tokio::test]
async fn layout_mismatch_and_duplicate_changes_do_not_touch_disk_or_extend_grants() {
    let f = Fixture::new().await;
    let meta = || Torrent::parse(&single(b"abc", 4)).unwrap();
    assert_eq!(
        meta()
            .add(&f.h, vec![f.selected("out", 1)], false)
            .await
            .err(),
        Some(BtError::Layout)
    );
    assert!(!f.dir.path().join("out").exists());
    let mut item = f.selected("out", 3);
    if let Entry::Selected { share, .. } = &mut item {
        *share = false;
    }
    let t = meta().add(&f.h, vec![item], true).await.unwrap();
    assert_eq!(
        meta()
            .add(&f.h, vec![f.selected("out", 3)], false)
            .await
            .err(),
        Some(BtError::Kernel(download_kernel::Error::Conflict))
    );
    assert!(f.h.snapshot(t.id()).await.unwrap().task.paused);
    f.close().await;
}

#[tokio::test]
async fn empty_selection_finishes_without_an_artificial_wire_request() {
    let f = Fixture::new().await;
    let t = f.task(b"", 4).await;
    // 多个会话可能同时看到完成条件，只有一次提交，其余会话也能转入做种。
    let (a, b, c) = tokio::join!(
        t.finish_if_ready(),
        t.finish_if_ready(),
        t.finish_if_ready()
    );
    assert_eq!([a, b, c], [Ok(true); 3]);
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    f.close().await;
}

#[tokio::test]
async fn private_torrents_cannot_use_an_unverified_manual_route() {
    let f = Fixture::new().await;
    let mut data = single(b"abc", 4);
    data.truncate(data.len() - 2);
    data.extend(b"7:privatei1eee");
    let torrent = Torrent::parse(&data).unwrap();
    assert!(torrent.is_private());
    let task = torrent
        .add(&f.h, vec![f.selected("out", 3)], false)
        .await
        .unwrap();
    assert_eq!(
        task.connect(
            "127.0.0.1:1234".parse().unwrap(),
            config(),
            Instant::now() + TIME
        )
        .await,
        Err(BtError::Unsupported)
    );
    assert!(f.h.network().sources(task.id()).is_empty());
    f.close().await;
}
