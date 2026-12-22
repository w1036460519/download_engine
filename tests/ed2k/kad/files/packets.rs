//! 用独立组帧核对文件请求的字节序、数量边界、用户身份及撤权行为。
use super::*;

pub(super) async fn route(udp: &UdpSocket, node: &Node, key: [u8; 16], kind: u8) {
    assert_eq!(recv(udp, node).await, [0xe4, 1]);
    send(udp, node, &bootstrap(SEED, &[])).await;
    let proof = challenge(udp, node, SEED).await;
    assert_ne!(proof[3..19], wire_id(key));
    send(udp, node, &found(&proof, &[])).await;
    let mut expected = find(key, SEED);
    expected[2] = kind;
    assert_eq!(recv(udp, node).await, expected);
    send(udp, node, &found(&expected, &[])).await;
}

pub(super) fn query(key: [u8; 16], size: u64) -> Vec<u8> {
    let mut out = vec![0xe4, 0x34];
    out.extend(wire_id(key));
    out.extend([0; 2]);
    out.extend(size.to_le_bytes());
    out
}

pub(super) fn hit(user: [u8; 16], port: u16, kind: u8, options: u8, size: Option<u64>) -> Vec<u8> {
    let mut out = wire_id(user).to_vec();
    out.push(5 + u8::from(size.is_some()));
    out.extend([
        9, 1, 0, 0xff, kind, 3, 1, 0, 0xfe, 1, 0, 0, 127, 8, 1, 0, 0xfd,
    ]);
    out.extend(port.to_le_bytes());
    out.extend([8, 1, 0, 0xfc, 0x40, 0x12, 9, 1, 0, 0xf3, options]);
    if let Some(n) = size {
        out.extend([11, 1, 0, 2]);
        out.extend(n.to_le_bytes());
    }
    out
}

pub(super) fn result(key: [u8; 16], rows: &[Vec<u8>]) -> Vec<u8> {
    let mut out = vec![0xe4, 0x3b];
    out.extend(wire_id(SEED));
    out.extend(wire_id(key));
    out.extend((rows.len() as u16).to_le_bytes());
    for r in rows {
        out.extend(r);
    }
    out
}

#[tokio::test]
async fn large_query_accepts_multiple_batches_and_rejects_invalid_direct_candidates() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let key = *b"my-file-hash-xyz";
    let size = (1u64 << 32) + 37;
    let task = f.add(&url(size, key)).await;
    let track = node.track(&task, READER, local()).await.unwrap();
    let wire = async {
        route(&udp, &node, key, 2).await;
        assert_eq!(recv(&udp, &node).await, query(key, size));
        let bad = hit([99; 16], 5000, 4, 0, None);
        let mut wrong = result(key, std::slice::from_ref(&bad));
        wrong[2] ^= 1;
        send(&udp, &node, &wrong).await;
        send(&udp, &node, &result([8; 16], std::slice::from_ref(&bad))).await;
        let mut truncated = result(key, &[bad.clone(), bad.clone()]);
        truncated.pop();
        send(&udp, &node, &truncated).await;
        let mut over = result(key, &[bad]);
        over[34] = 51;
        send(&udp, &node, &over).await;
        let mut many = vec![hit(USER, 4701, 4, 0, None)];
        many.extend((1..=49).map(|n| hit([n; 16], 5000, 5, 0, None)));
        let batch = result(key, &many);
        assert!(batch.len() > 1024);
        send(&udp, &node, &batch).await;
        send(
            &udp,
            &node,
            &result(
                key,
                &[
                    hit(USER, 4703, 4, 0, None),
                    hit([6; 16], 4701, 4, 0, None),
                    hit([7; 16], 4704, 4, 0, Some(size - 1)),
                    hit([8; 16], 4705, 1, 0, None),
                    hit([9; 16], 4706, 4, 4, None),
                    hit(READER, 4707, 4, 0, None),
                    hit([10; 16], 4708, 6, 0, None),
                    hit([11; 16], 4709, 4, 0, Some(size)),
                ],
            ),
        )
        .await;
    };
    let (r, ()) = tokio::join!(track.search(deadline()), wire);
    let r = r.unwrap();
    assert_eq!((r.requests, r.responses, r.peers.len()), (1, 1, 2));
    assert_eq!(r.peers[0].user_hash(), USER);
    assert_eq!(r.peers[1].address(), "127.0.0.1:4709".parse().unwrap());
    assert_eq!(r.peers[1].user_hash(), [11; 16]);
    assert!(
        matches!(track.search(deadline()).await,Err(Ed2kError::Network(NetworkError::RetryAt(at))) if at==r.next)
    );
    let before = f.h.network().usage().recent_dials;
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    assert_eq!(
        track.connect(&r.peers[0], client(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    assert_eq!(f.h.network().usage().recent_dials, before);
    node.shutdown().await;
    f.close().await;
}

pub(in crate::kad) fn publication(key: [u8; 16], tcp: u16, udp: u16, size: u32) -> Vec<u8> {
    let mut p = vec![0xe4, 0x44];
    p.extend(wire_id(key));
    p.extend(wire_id(USER));
    p.extend([5, 9, 1, 0, 0xff, 1, 8, 1, 0, 0xfd]);
    p.extend(tcp.to_le_bytes());
    p.extend([8, 1, 0, 0xfc]);
    p.extend(udp.to_le_bytes());
    p.extend([9, 1, 0, 0xf3, 1, 3, 1, 0, 2]);
    p.extend(size.to_le_bytes());
    p
}

#[tokio::test]
async fn publication_binds_user_and_ports_and_only_matching_ack_counts() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let (node, listener, c) = publisher(&f, address(&udp)).await;
    let task = seed(&f, b"wire").await;
    let key = digest(b"wire");
    let track = node.track(&task, USER, local()).await.unwrap();
    observe(&task, &listener, c).await;
    let wire = async {
        route(&udp, &node, key, 4).await;
        assert_eq!(
            recv(&udp, &node).await,
            publication(key, c.port.get(), node.local_addr().port(), 4)
        );
        let mut ack = vec![0xe4, 0x4b];
        ack.extend(wire_id(key));
        ack.push(101);
        send(&udp, &node, &ack).await;
        *ack.last_mut().unwrap() = 25;
        ack[3] ^= 1;
        send(&udp, &node, &ack).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(f.h.network().usage().kad_queries, 1);
        ack[3] ^= 1;
        send(&udp, &node, &ack).await;
    };
    let (r, ()) = tokio::join!(track.publish(deadline()), wire);
    let r = r.unwrap();
    assert_eq!((r.requests, r.responses), (1, 1));
    assert!(r.next > Instant::now() + Duration::from_secs(3 * 3600));
    drop(track);
    let again = node.track(&task, USER, local()).await.unwrap();
    assert!(
        matches!(again.publish(deadline()).await,Err(Ed2kError::Network(NetworkError::RetryAt(at))) if at==r.next)
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31 * 60)).await;
    assert!(matches!(
        again.publish(deadline()).await,
        Err(Ed2kError::Capability)
    ));
    tokio::time::resume();
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn index_requires_matching_port_fresh_challenge_and_no_claimed_ip() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![]).await;
    let key = digest(b"wire");
    let p = publication(key, 4662, 4672, 4);
    let service = node.serve_sources(local()).unwrap();
    let mut spoofed = p.clone();
    spoofed[34] += 1;
    spoofed.extend([3, 1, 0, 0xfe, 1, 0, 0, 127]);
    send(&udp, &node, &spoofed).await;
    send(&udp, &node, &[0xe4, 0x60]).await;
    assert_eq!(recv(&udp, &node).await[1], 0x61);
    assert_eq!(service.sources(), 0);
    send(&udp, &node, &p).await;
    assert_eq!(recv(&udp, &node).await, [0xe4, 1]);
    send(&udp, &node, &bootstrap(PUBLISHER, &[])).await;
    let q = challenge(&udp, &node, PUBLISHER).await;
    let mut wrong = found(&q, &[]);
    wrong[2] ^= 1;
    send(&udp, &node, &wrong).await;
    send(&udp, &node, &[0xe4, 0x60]).await;
    assert_eq!(recv(&udp, &node).await[1], 0x61);
    assert_eq!(service.sources(), 0);
    send(&udp, &node, &found(&q, &[])).await;
    let mut ack = vec![0xe4, 0x4b];
    ack.extend(wire_id(key));
    ack.push(3);
    assert_eq!(recv(&udp, &node).await, ack);
    assert_eq!(service.sources(), 1);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5 * 3600)).await;
    assert_eq!(service.sources(), 0);
    tokio::time::resume();
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn verified_large_tail_allows_both_search_and_publication_with_separate_clocks() {
    use download_kernel::ed2k::kad::Action;
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let (node, listener, c) = publisher(&f, address(&udp)).await;
    let (task, key, first) = blocks::verified_high_tail(&f).await;
    let t = node.track(&task, USER, local()).await.unwrap();
    observe(&task, &listener, c).await;
    let wire = async {
        route(&udp, &node, key, 2).await;
        assert_eq!(recv(&udp, &node).await, query(key, first + 3));
        send(&udp, &node, &result(key, &[])).await;
    };
    let (r, ()) = tokio::join!(t.next(deadline()), wire);
    assert_eq!(r.unwrap().action, Action::Search);
    let wire = async {
        let mut req = find(key, SEED);
        req[2] = 4;
        assert_eq!(recv(&udp, &node).await, req);
        send(&udp, &node, &found(&req, &[])).await;
        let mut expected = publication(key, c.port.get(), node.local_addr().port(), 0);
        expected[39] = 4; // 大文件直连类型
        expected.truncate(expected.len() - 8);
        expected.extend([11, 1, 0, 2]);
        expected.extend((first + 3).to_le_bytes());
        assert_eq!(recv(&udp, &node).await, expected);
        let mut ack = vec![0xe4, 0x4b];
        ack.extend(wire_id(key));
        ack.push(1);
        send(&udp, &node, &ack).await;
    };
    let (r, ()) = tokio::join!(t.next(deadline()), wire);
    assert_eq!(r.unwrap().action, Action::Publish);
    assert!(matches!(
        t.next(Instant::now() + Duration::from_millis(30)).await,
        Err(Ed2kError::Timeout)
    ));
    assert!(udp.try_recv_from(&mut [0; 64]).is_err());
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn candidate_must_present_the_advertised_user_in_tcp_hello() {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let listener = TcpListener::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let key = digest(b"data");
    let task = f.small(b"data").await;
    let t = node.track(&task, READER, local()).await.unwrap();
    let wire = async {
        route(&udp, &node, key, 2).await;
        assert_eq!(recv(&udp, &node).await, query(key, 4));
        send(
            &udp,
            &node,
            &result(
                key,
                &[hit(USER, listener.local_addr().unwrap().port(), 1, 0, None)],
            ),
        )
        .await;
    };
    let (r, ()) = tokio::join!(t.search(deadline()), wire);
    let peer = r.unwrap().peers.remove(0);
    let wrong = async {
        let (mut stream, _) = timeout(common::TIME, listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read(&mut stream).await.1, 1);
        stream
            .write_all(&hello_extended(true, 0, [7; 16]))
            .await
            .unwrap();
        assert_eq!(
            timeout(common::TIME, stream.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    };
    let (r, ()) = tokio::join!(t.connect(&peer, client(), deadline()), wrong);
    assert_eq!(
        r,
        Err(Ed2kError::Network(NetworkError::Failed(
            download_kernel::network::Failure::Credentials
        )))
    );
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.recoverable, 0);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(301)).await;
    assert_eq!(
        t.connect(&peer, client(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    tokio::time::resume();
    node.shutdown().await;
    f.close().await;
}
