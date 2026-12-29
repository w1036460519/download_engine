//! 由独立对端逐字段构造 BEP 10、BEP 9 帧，不复用实现的编码逻辑。
use super::*;

type Fetch = JoinHandle<Result<Metadata, BtError>>;

async fn open(pending: &MagnetTask, hash: [u8; 20]) -> (TcpStream, Fetch) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let job = start(pending, &l);
    (handshake_on(&l, hash).await, job)
}

fn start(pending: &MagnetTask, l: &TcpListener) -> Fetch {
    let address = l.local_addr().unwrap();
    let task = pending.clone();
    tokio::spawn(async move { task.fetch(address, config(), Instant::now() + TIME).await })
}

pub(crate) async fn handshake_on(l: &TcpListener, hash: [u8; 20]) -> TcpStream {
    let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    s.read_exact(&mut hello).await.unwrap();
    assert_eq!(hello.as_slice(), advertised(hash, OUR));
    s.write_all(&extended(hash, THEIR)).await.unwrap();
    assert_eq!(read(&mut s).await, b"\x14\x00d1:md11:ut_metadatai1eee");
    s
}

pub(crate) fn greeting(id: u8, size: usize) -> Vec<u8> {
    format!("\x14\x00d1:md11:ut_metadatai{id}ee13:metadata_sizei{size}ee").into_bytes()
}
pub(crate) fn body(index: usize, total: usize, raw: &[u8]) -> Vec<u8> {
    let mut response =
        format!("\x14\x01d8:msg_typei1e5:piecei{index}e10:total_sizei{total}ee").into_bytes();
    response.extend(raw);
    response
}
async fn begin(f: &Fixture, raw: &[u8]) -> (TcpStream, Fetch, MagnetTask) {
    let task = add(f, &uri(raw), false).await;
    let (mut s, job) = open(&task, Sha1::digest(raw).into()).await;
    send(&mut s, &greeting(7, raw.len())).await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    (s, job, task)
}

#[tokio::test]
async fn invalid_sizes_rejected_and_missing_size_probes_block_zero() {
    let f = Fixture::new().await;
    let meta = single(b"abcd", 4);
    let raw = &meta[7..meta.len() - 1];
    let task = add(&f, &uri(raw), false).await;
    for hello in [
        b"\x14\x00d1:mdee".to_vec(),
        greeting(7, 0),
        greeting(7, (16 << 20) + 1),
        b"\x14\x00d1:md11:ut_metadatai7ee13:metadata_sizei-1ee".to_vec(),
        b"\x14\x00d1:md11:ut_metadatai7ee13:metadata_size1:1e".to_vec(),
    ] {
        let (mut s, job) = open(&task, Sha1::digest(raw).into()).await;
        send(&mut s, &hello).await;
        assert_eq!(job.await.unwrap().err(), Some(BtError::MetadataSize));
        // 对端应直接读到 EOF，不能收到用来探测大小的第 0 块请求。
        assert_eq!(timeout(TIME, s.read(&mut [0])).await.unwrap().unwrap(), 0);
    }
    let (mut s, job) = open(&task, Sha1::digest(raw).into()).await;
    send(&mut s, b"\x14\x00d1:md11:ut_metadatai7eee").await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut s, &body(0, raw.len(), raw)).await;
    assert_eq!(job.await.unwrap().unwrap().metainfo(), meta);
    f.close().await;
}

#[tokio::test]
async fn pending_extension_handshakes_leave_metadata_slots_for_a_valid_peer() {
    let f = Fixture::new().await;
    let meta = single(b"abcd", 4);
    let raw = &meta[7..meta.len() - 1];
    let task = add(&f, &uri(raw), false).await;
    let hash = Sha1::digest(raw).into();
    let a = open(&task, hash).await;
    let b = open(&task, hash).await;
    let (mut s, job) = open(&task, hash).await;
    send(&mut s, &greeting(7, raw.len())).await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
    send(&mut s, &body(0, raw.len(), raw)).await;
    assert_eq!(job.await.unwrap().unwrap().metainfo(), meta);
    for (mut s, job) in [a, b] {
        send(&mut s, &greeting(7, 0)).await;
        assert_eq!(job.await.unwrap().err(), Some(BtError::MetadataSize));
    }
    f.close().await;
}

#[tokio::test]
async fn extension_ids_are_directional_and_remapped_while_fetching_multiple_blocks() {
    let f = Fixture::new().await;
    let meta = single(&vec![b'a'; 900], 1);
    let raw = &meta[7..meta.len() - 1];
    let (mut s, job, task) = begin(&f, raw).await;
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    send(&mut s, b"\x14\x01d8:msg_typei0e5:piecei0ee").await;
    assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei2e5:piecei0ee");
    send(&mut s, b"\x14\x00d1:md11:ut_metadatai13eee").await;
    send(&mut s, &body(0, raw.len(), &raw[..16384])).await;
    assert_eq!(read(&mut s).await, b"\x14\x0dd8:msg_typei0e5:piecei1ee");
    send(&mut s, &body(1, raw.len(), &raw[16384..])).await;
    assert_eq!(job.await.unwrap().unwrap().metainfo(), meta);
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!(
        (state.selected_size, state.shareable, state.written),
        (None, 0, 0)
    );
    f.close().await;
}

#[tokio::test]
async fn skips_unrelated_metadata_and_accepts_only_matching_data() {
    let f = Fixture::new().await;
    let meta = single(b"abcd", 4);
    let raw = &meta[7..meta.len() - 1];
    let (mut s, job, _task) = begin(&f, raw).await;
    send(&mut s, &body(1, raw.len(), raw)).await;
    send(&mut s, &body(0, raw.len() + 1, raw)).await;
    send(&mut s, &body(0, raw.len(), &raw[1..])).await;
    send(&mut s, b"\x14\x01broken").await;
    send(&mut s, b"\x14\x01d8:msg_typei2e5:piecei7ee").await;
    send(&mut s, &body(0, raw.len(), raw)).await;
    assert_eq!(job.await.unwrap().unwrap().metainfo(), meta);
    f.close().await;
}

#[tokio::test]
async fn rejects_bad_identity_and_invalid_handshake_without_publishing() {
    let meta = single(b"abcd", 4);
    let raw = &meta[7..meta.len() - 1];
    let mut corrupt = raw.to_vec();
    corrupt[0] = 0;
    for (msg, expected) in [
        (body(0, raw.len(), &corrupt), BtError::Identity),
        (greeting(7, raw.len() + 1), BtError::Wire),
        (greeting(7, 1 << 28), BtError::Wire),
        (greeting(0, raw.len()), BtError::MetadataRejected),
        (b"\x14\x00d1:mde1:mdee".to_vec(), BtError::Wire),
        (
            b"\x14\x01d8:msg_typei2e5:piecei0ee".to_vec(),
            BtError::MetadataRejected,
        ),
    ] {
        // 每例使用不同的随机对端，分别建库，避免上一例尚未过期的来源干扰下一例。
        let f = Fixture::new().await;
        let (mut s, job, task) = begin(&f, raw).await;
        send(&mut s, &msg).await;
        assert_eq!(job.await.unwrap().err(), Some(expected));
        let state = f.h.snapshot(task.id()).await.unwrap().task;
        assert_eq!(
            (state.selected_size, state.shareable, state.written),
            (None, 0, 0)
        );
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
        f.close().await;
    }
}

#[tokio::test]
async fn private_info_and_v2_truncated_identity_cannot_authorize_an_untrusted_peer() {
    let f = Fixture::new().await;
    let mut meta = single(b"abcd", 4);
    meta.truncate(meta.len() - 2);
    meta.extend(b"7:privatei1eee");
    let raw = &meta[7..meta.len() - 1];
    let (mut s, job, _) = begin(&f, raw).await;
    send(&mut s, &body(0, raw.len(), raw)).await;
    assert_eq!(job.await.unwrap().err(), Some(BtError::Private));
    let mut hash: [u8; 32] = Sha256::digest(raw).into();
    hash[31] ^= 1;
    let link = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash));
    let task = add(&f, &link, false).await;
    let (mut s, job) = open(&task, hash[..20].try_into().unwrap()).await;
    send(&mut s, &greeting(14, raw.len())).await;
    assert_eq!(read(&mut s).await[1], 14);
    send(&mut s, &body(0, raw.len(), raw)).await;
    assert_eq!(job.await.unwrap().err(), Some(BtError::Identity));
    assert_eq!(f.h.network().usage().negotiations, 0);
    f.close().await;
}

#[tokio::test]
async fn full_metadata_budget_waits_on_the_open_socket_and_resumes_after_release() {
    let f = Fixture::new().await;
    let task = add(&f, &uri(b"same"), false).await;
    let hash = Sha1::digest(b"same").into();
    let mut live = Vec::new();
    for i in 0..3 {
        let (mut s, job) = open(&task, hash).await;
        send(&mut s, &greeting(7, 16 * 1024 * 1024)).await;
        if i < 2 {
            assert_eq!(read(&mut s).await[1], 7);
        } else {
            assert!(
                timeout(std::time::Duration::from_millis(80), s.peek(&mut [0]))
                    .await
                    .is_err()
            );
        }
        live.push((s, job));
    }
    for i in [0, 2, 1] {
        let (s, job) = &mut live[i];
        if i == 2 {
            assert_eq!(read(s).await[1], 7);
        }
        send(s, b"\x14\x01d8:msg_typei2e5:piecei0ee").await;
        assert_eq!(job.await.unwrap().err(), Some(BtError::MetadataRejected));
    }
    f.close().await;
}

#[tokio::test]
async fn pause_and_remove_cancel_pending_fetch_and_release_connection_and_memory_budget() {
    let f = Fixture::new().await;
    let (mut a, j1, t) = begin(&f, b"first").await;
    let (mut b, j2, u) = begin(&f, b"second").await;
    // 两个小请求在途时，第三个仍可直接发出请求。
    let (mut s, j, _) = begin(&f, b"third").await;
    for cmd in [
        Command::Pause(Target::Task(t.id())),
        Command::Remove(u.id()),
    ] {
        timeout(TIME, f.h.submit(cmd).await.unwrap().wait())
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(j1.await.unwrap().err(), Some(BtError::Cancelled));
    assert_eq!(j2.await.unwrap().err(), Some(BtError::Cancelled));
    assert_eq!(a.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(b.read(&mut [0]).await.unwrap(), 0);
    send(&mut s, b"\x14\x01d8:msg_typei2e5:piecei0ee").await;
    assert_eq!(j.await.unwrap().err(), Some(BtError::MetadataRejected));
    f.close().await;
}

#[tokio::test]
async fn v2_piece_layer_crosses_512_nodes_and_authenticates_the_padded_tail() {
    use crate::encoding::*;
    let mut leaves = vec![digest(b"x"); 513];
    leaves.resize(1024, [0; 32]);
    let mut levels = vec![leaves];
    for i in 0..10 {
        let parents = levels[i]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[a, b]| pair(*a, *b))
            .collect::<Vec<_>>();
        levels.push(parents);
    }
    let root = levels[10][0];
    let info = dict(&[
        (b"file tree", dict(&[(b"x", file(513 * LEAF, Some(root)))])),
        (b"meta version", int(2)),
        (b"name", bytes(b"x")),
        (b"piece length", int(LEAF)),
    ]);
    let hash = digest(&info);
    let uri = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash));
    let f = Fixture::new().await;
    let task = add(&f, &uri, false).await;
    for damage in [
        Some(BtError::Proof),
        Some(BtError::MetadataRejected),
        Some(BtError::Wire),
        None,
    ] {
        let (mut s, job) = open(&task, hash[..20].try_into().unwrap()).await;
        send(&mut s, &greeting(7, info.len())).await;
        assert_eq!(read(&mut s).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
        send(&mut s, &body(0, info.len(), &info)).await;
        let q = [0, 0, 512, 9];
        assert_eq!(read(&mut s).await, message(21, root, q, &[]));
        let mut nodes = levels[0][..512].to_vec();
        nodes.push(levels[9][1]);
        send(&mut s, &message(22, root, q, &nodes)).await;
        let mut tail = [0, 512, 2, 9];
        assert_eq!(read(&mut s).await, message(21, root, tail, &[]));
        let mut nodes = levels[0][512..514].to_vec();
        for (i, level) in levels.iter().enumerate().take(10).skip(1) {
            nodes.push(level[(512 >> i) ^ 1]);
        }
        match damage {
            Some(BtError::Proof) => nodes.last_mut().unwrap()[0] ^= 1,
            Some(BtError::Wire) => tail[1] = 514,
            _ => {}
        }
        if damage == Some(BtError::MetadataRejected) {
            send(&mut s, &message(23, root, tail, &[])).await;
        } else {
            send(&mut s, &message(22, root, tail, &nodes)).await;
        }
        let result = job.await.unwrap();
        if damage.is_some() {
            assert_eq!(result.err(), damage);
        } else {
            let layers = dict(&[(&root, bytes(levels[0][..513].as_flattened()))]);
            assert_eq!(
                result.unwrap().metainfo(),
                dict(&[(b"info", info.clone()), (b"piece layers", layers)])
            );
        }
        assert_eq!(
            f.h.snapshot(task.id()).await.unwrap().task.selected_size,
            None
        );
    }
    f.close().await;
}

#[tokio::test]
async fn btih_uses_one_connection_without_requesting_file_tree_layers() {
    use crate::encoding::*;
    let f = Fixture::new().await;
    let leaves = [digest(&vec![1; LEAF]), digest(&vec![2; LEAF])];
    let root = pair(leaves[0], leaves[1]);
    let pieces = [Sha1::digest(vec![1; LEAF]), Sha1::digest(vec![2; LEAF])].concat();
    for name in [b"y", b"x"] {
        let raw = dict(&[
            (b"file tree", dict(&[(b"x", file(SIZE, Some(root)))])),
            (b"length", int(SIZE)),
            (b"meta version", int(2)),
            (b"name", bytes(name)),
            (b"piece length", int(LEAF)),
            (b"pieces", bytes(&pieces)),
        ]);
        let task = add(&f, &uri(&raw), false).await;
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let before = f.h.network().usage().recent_dials;
        let job = start(&task, &l);
        let mut first = handshake_on(&l, Sha1::digest(&raw).into()).await;
        send(&mut first, &greeting(7, raw.len())).await;
        assert_eq!(read(&mut first).await, b"\x14\x07d8:msg_typei0e5:piecei0ee");
        send(&mut first, &body(0, raw.len(), &raw)).await;
        assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
        let torrent = job.await.unwrap().unwrap().into_torrent();
        assert_eq!(torrent.identity().sha1(), task.magnet().identity().sha1());
        assert_eq!(torrent.identity().sha256(), None);
        assert_eq!(f.h.network().usage().recent_dials, before + 1);
    }
    f.close().await;
}

#[tokio::test]
async fn binding_revokes_metadata_session_and_disallows_reopening_it() {
    let f = Fixture::new().await;
    let meta = single(b"data", 4);
    let (mut socket, job, pending) = begin(&f, &meta[7..meta.len() - 1]).await;
    let task = pending
        .bind(Torrent::parse(&meta).unwrap(), vec![f.selected("out", 4)])
        .await
        .unwrap();
    assert_eq!(task.id(), pending.id());
    assert_eq!(job.await.unwrap().err(), Some(BtError::Cancelled));
    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
    let before = f.h.network().usage().recent_dials;
    let stale = pending
        .fetch(
            "127.0.0.1:1".parse().unwrap(),
            config(),
            Instant::now() + TIME,
        )
        .await;
    assert_eq!(stale.err(), Some(BtError::Kernel(Error::Conflict)));
    assert_eq!(f.h.network().usage().recent_dials, before);
    f.close().await;
}
