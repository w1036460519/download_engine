//! 双向传输、暂停和恢复。
use super::*;

#[tokio::test]
async fn verifies_leaf_proofs_and_serves_padded_tail_after_restart() {
    let f = Fixture::new().await;
    let sample = Sample::new();
    let t = sample.complete(&f).await;
    let id = t.id();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), sample.data);
    let units = f.h.units(id).await.unwrap();
    assert_eq!(units.len(), 3);
    assert_eq!(
        units[2].evidence,
        Evidence::BtV2Piece {
            root: sample.pieces[2],
            height: 1
        }
    );
    assert_eq!(units[2].range, 65536..65539);
    let f = Fixture::open(f.close().await).await;
    let seed = sample.add(&f).await;
    assert_eq!(seed.id(), id);
    f.h.management().prepare_task(id).await.unwrap();
    let (mut s, job) = outbound(&seed).await;
    assert_eq!(read(&mut s).await, [5, 0xe0]);
    // 未解除 choke 也可以请求叶层、片层和局部证明。
    for i in 0..3 {
        send(&mut s, &sample.query(21, i)).await;
        assert_eq!(read(&mut s).await, sample.response(i));
    }
    for (fields, nodes) in [
        ([1, 0, 4, 1], sample.pieces.to_vec()),
        ([0, 4, 2, 0], sample.leaves[4..6].to_vec()),
        ([0, 0, 8, 2], sample.leaves.to_vec()),
        (
            [1, 2, 2, 1],
            vec![
                sample.pieces[2],
                sample.pieces[3],
                pair(sample.pieces[0], sample.pieces[1]),
            ],
        ),
    ] {
        send(&mut s, &message(21, sample.root, fields, &[])).await;
        assert_eq!(read(&mut s).await, message(22, sample.root, fields, &nodes));
    }
    assert_eq!(f.h.snapshot(id).await.unwrap().task.uploaded, 0);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 2, 0, 3)).await;
    assert_eq!(read(&mut s).await, piece(2, 0, b"eee"));
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(f.h.snapshot(id).await.unwrap().task.uploaded, 3);
    f.close().await;
}
#[tokio::test]
async fn pause_during_hash_request_drops_claim_and_reopens_the_same_task() {
    let sample = Sample::new();
    let f = Fixture::new().await;
    let t = sample.add(&f).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xe0, 0).await;
    sample.serve(&mut s, 0, false).await;
    assert_eq!(read(&mut s).await, sample.query(21, 1));
    let op =
        f.h.submit(Command::Pause(Target::Task(t.id())))
            .await
            .unwrap();
    timeout(TIME, op.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    let f = Fixture::open(f.close().await).await;
    let next = sample.add(&f).await;
    assert_eq!(next.id(), t.id());
    f.h.submit(Command::Resume(Target::Task(next.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    f.h.management().prepare_task(next.id()).await.unwrap();
    let (mut s, job) = outbound(&next).await;
    start(&mut s, 0xe0, 0x80).await;
    sample.serve(&mut s, 1, false).await;
    sample.serve(&mut s, 2, false).await;
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), sample.data);
    f.close().await;
}

#[tokio::test]
async fn restored_v2_upload_reads_the_requested_range_without_rehashing_the_piece() {
    let f = Fixture::new().await;
    let sample = Sample::new();
    let id = sample.add(&f).await.id();
    f.commit_piece(
        id,
        0,
        &sample.data[..SIZE],
        Evidence::BtV2Piece {
            root: sample.pieces[0],
            height: 1,
        },
    )
    .await;
    let dir = f.close().await;
    let mut changed = sample.data[..SIZE].to_vec();
    changed[SIZE - 1] ^= 1;
    fs::write(dir.path().join("out"), &changed).unwrap();
    let f = Fixture::open(dir).await;
    let restored = sample.add(&f).await;
    assert_eq!(restored.id(), id);
    assert_eq!(
        f.h.snapshot(id).await.unwrap().task.recoverable,
        SIZE as u64
    );
    let end = SIZE as u64;
    let range = end - 1..end;
    let upload = f.h.upload_ready(id, range.clone()).await.unwrap();
    let request = upload
        .try_reserve(
            download_kernel::transfer::DiskId(1),
            range,
            Instant::now() + TIME,
        )
        .unwrap();
    let mut data = f.h.read_upload(request).await.unwrap();
    data.send(|bytes| {
        assert_eq!(bytes, &changed[SIZE - 1..]);
        Ok(bytes.len())
    })
    .await
    .unwrap();
    drop(data);
    drop(upload);
    assert_eq!(f.h.units(id).await.unwrap().len(), 1);
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, end);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    f.close().await;
}

#[tokio::test]
async fn missing_v2_file_loses_all_its_pieces_at_dispatch_then_downloads_again() {
    let sample = Sample::new();
    let f = Fixture::new().await;
    let t = sample.complete(&f).await;
    let dir = f.close().await;
    fs::remove_file(dir.path().join("out")).unwrap();
    let f = Fixture::open(dir).await;
    let next = sample.add(&f).await;
    assert_eq!(next.id(), t.id());
    assert_eq!(
        f.h.snapshot(next.id()).await.unwrap().task.recoverable,
        sample.data.len() as u64
    );
    f.h.management().prepare_task(next.id()).await.unwrap();
    assert_eq!(f.h.snapshot(next.id()).await.unwrap().task.recoverable, 0);
    let (mut s, job) = outbound(&next).await;
    start(&mut s, 0xe0, 0).await;
    for i in 0..3 {
        sample.serve(&mut s, i, false).await;
    }
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), sample.data);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_kernels_transfer_a_v2_file_with_proofs_in_both_connection_roles() {
    let sample = Sample::new();
    let a = Fixture::new().await;
    let seed = sample.complete(&a).await;
    let b = Fixture::new().await;
    let download = sample.add(&b).await;
    transfer_between(&seed, &download, &b.h).await;
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), sample.data);
    assert_eq!(
        a.h.snapshot(seed.id()).await.unwrap().task.uploaded,
        sample.data.len() as u128
    );
    assert_eq!(
        b.h.snapshot(download.id()).await.unwrap().task.download,
        Download::Completed
    );
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn verified_piece_and_proof_are_available_during_download_and_obey_the_upload_gate() {
    use download_kernel::Limit;
    let f = Fixture::new().await;
    let sample = Sample::new();
    let t = sample.add(&f).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xe0, 0).await;
    sample.serve(&mut s, 0, false).await;
    assert_eq!(read(&mut s).await, sample.query(21, 1));
    send(&mut s, &sample.query(21, 0)).await;
    assert_eq!(read(&mut s).await, sample.response(0));
    send(&mut s, &sample.query(21, 1)).await;
    assert_eq!(read(&mut s).await, sample.query(23, 1));
    let gate = Scope::Task(t.id(), Upload);
    f.h.bandwidth().set_limit(gate, Limit::Blocked);
    send(&mut s, &sample.query(21, 0)).await;
    assert_eq!(read(&mut s).await, sample.query(23, 0));
    f.h.bandwidth().set_limit(gate, Limit::Unlimited);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, piece(0, 0, b"aaaa"));
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.shareable, state.uploaded), (SIZE as u64, 4));
    assert_ne!(state.download, Download::Completed);
    let op =
        f.h.submit(Command::Pause(Target::Task(t.id())))
            .await
            .unwrap();
    timeout(TIME, op.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    f.close().await;
}

#[tokio::test]
async fn non_dividing_disk_windows_still_hash_at_leaf_boundaries() {
    // 片长远大于单文件，树高由两个实际叶块决定。6000 字节的窗口不能跨过叶块末端。
    let f = Fixture::with_disk_window(tempfile::tempdir().unwrap(), 6000).await;
    let data = vec![8; LEAF + 11];
    let hashes = [digest(&data[..LEAF]), digest(&data[LEAF..])];
    let root = pair(hashes[0], hashes[1]);
    let raw = torrent(
        dict(&[(b"x", file(data.len(), Some(root)))]),
        8 * LEAF,
        dict(&[]),
    );
    let task = Torrent::parse(&raw)
        .unwrap()
        .add(&f.h, vec![f.selected("out", data.len() as u64)], false)
        .await
        .unwrap();
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0x80, 0).await;
    let fields = [0, 0, 2, 0];
    assert_eq!(read(&mut s).await, message(21, root, fields, &[]));
    send(&mut s, &message(22, root, fields, &hashes)).await;
    for (pos, n) in [(0, 6000), (6000, 6000), (12000, LEAF - 12000), (LEAF, 11)] {
        assert_eq!(read(&mut s).await, request(6, 0, pos as u32, n as u32));
        send(&mut s, &piece(0, pos as u32, &data[pos..pos + n])).await;
    }
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &message(21, root, fields, &[])).await;
    assert_eq!(read(&mut s).await, message(22, root, fields, &hashes));
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), data);
    f.close().await;
}

#[tokio::test]
async fn mse_rc4_preserves_v2_proofs_and_short_final_block() {
    let sample = Sample::new();
    let a = Fixture::new().await;
    let source = sample.complete(&a).await;
    let b = Fixture::new().await;
    let dest = sample.add(&b).await;
    let cfg = mse::required();
    let handshakes = crate::observe_handshakes();
    transfer_with(&source, &dest, &b.h, cfg, cfg, None).await;
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), sample.data);
    assert_eq!(handshakes("Rc4"), (1, 1));
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn magnet_btmh_fetches_piece_layer_then_downloads_and_seeds() {
    use download_kernel::bt::Swarm;
    let sample = Sample::new();
    let a = Fixture::new().await;
    let source = sample.complete(&a).await;
    let b = Fixture::new().await;
    let hash = source.torrent().info_hash_v2().unwrap();
    let link = format!("magnet:?xt=urn:btmh:1220{}", hex::encode(hash));
    let pending = magnet::add(&b, &link, false).await;
    let fetched = magnet::resolve(&source, &pending, Swarm::V2).await;
    assert_eq!(fetched.metainfo(), sample.metainfo());
    assert_eq!(
        b.h.snapshot(pending.id()).await.unwrap().task.selected_size,
        None
    );
    let task = pending
        .bind(
            fetched.into_torrent(),
            vec![b.selected("out", sample.data.len() as u64)],
        )
        .await
        .unwrap();
    assert_eq!(task.id(), pending.id());
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0xe0, 0).await;
    for i in 0..3 {
        sample.serve(&mut s, i, false).await;
    }
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &request(6, 2, 0, 3)).await;
    assert_eq!(read(&mut s).await, piece(2, 0, &sample.data[4 * LEAF..]));
    drop(s);
    job.await.unwrap().unwrap();
    let b = Fixture::open(b.close().await).await;
    let restored = magnet::add(&b, &link, false).await;
    let task = restored
        .bind(
            Torrent::parse(&sample.metainfo()).unwrap(),
            vec![b.selected("out", sample.data.len() as u64)],
        )
        .await
        .unwrap();
    let state = b.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.shareable, state.uploaded),
        (Download::Completed, sample.data.len() as u64, 3)
    );
    b.close().await;
    a.close().await;
}

#[tokio::test]
async fn tracker_btmh_reuses_announce_and_peer_across_mse_metadata_binding_and_download() {
    use crate::tracker::{announce, compact, endpoint, response, server, settings};
    use download_kernel::bt::{
        Swarm,
        tracker::{Client, Event},
    };
    let sample = Sample::new();
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let seed = sample.complete(&a).await;
    let tracker = server().await;
    let origin = server().await;
    let hash = seed.torrent().info_hash_v2().unwrap();
    let link = format!(
        "magnet:?xt=urn:btmh:1220{}&tr={}",
        hex::encode(hash),
        percent_encoding::utf8_percent_encode(
            &endpoint(&tracker),
            percent_encoding::NON_ALPHANUMERIC
        )
    );
    let pending = magnet::add(&b, &link, false).await;
    let mut settings = settings();
    settings.peer_id = THEIR;
    let mut session = Client::new(settings)
        .unwrap()
        .public_magnet(&pending, Swarm::V2)
        .unwrap();
    let (first, request) = announce(
        &tracker,
        &mut session,
        &response(&compact(origin.local_addr().unwrap())),
    )
    .await;
    assert_eq!(first.event, Event::Started);
    let sent_hash = request
        .split("info_hash=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    assert_eq!(
        percent_encoding::percent_decode_str(sent_hash).collect::<Vec<_>>(),
        hash[..20]
    );
    let serve = || async {
        let (s, _) = timeout(TIME, origin.accept()).await.unwrap().unwrap();
        seed.accept(s, mse::required(), Instant::now() + TIME)
            .await
            .unwrap();
    };
    let cfg = Config {
        peer_id: THEIR,
        expected_peer: Some(OUR),
        ..mse::required()
    };
    let handshakes = crate::observe_handshakes();
    let ((), metadata) = tokio::join!(serve(), first.peers[0].fetch(cfg, Instant::now() + TIME));
    let metadata = metadata.unwrap();
    assert_eq!(metadata.metainfo(), sample.metainfo());
    let (bound, peers) = session
        .bind(metadata, vec![b.selected("out", sample.data.len() as u64)])
        .await
        .unwrap();
    assert_eq!(bound.id(), pending.id());
    assert_eq!(
        bound.torrent().trackers()[0][0].as_str(),
        endpoint(&tracker)
    );
    assert!(
        timeout(
            Duration::from_millis(30),
            session.next(Instant::now() + TIME)
        )
        .await
        .is_err()
    );
    stop_on_completion(&bound, &b.h).await;
    let ((), done) = tokio::join!(serve(), peers[0].connect(cfg, Instant::now() + TIME));
    done.unwrap();
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), sample.data);
    assert_eq!(handshakes("Rc4"), (2, 2));
    let (completed, request) = announce(&tracker, &mut session, &response(&[])).await;
    assert_eq!(completed.event, Event::Completed);
    assert!(request.contains(&format!("downloaded={}&left=0", sample.data.len())));
    let (stopped, request) = announce(&tracker, &mut session, &response(&[])).await;
    assert_eq!(stopped.event, Event::Stopped);
    assert!(request.contains("&event=stopped"));
    assert!(stopped.next.is_none());
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn dht_pure_btmh_discovers_then_fetches_full_identity_layers_and_body() {
    let a = Fixture::new().await;
    let (seed, data) = dht_seed(&a).await;
    crate::dht::transfer(&a, &seed, &data, download_kernel::bt::Swarm::V2).await;
    a.close().await;
}
