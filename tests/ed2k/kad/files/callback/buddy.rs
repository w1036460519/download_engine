//! 独立拼接 Buddy 协商、控制连接、保活及转发，不依赖内核编解码实现。
use super::*;
use crate::kad::probes::greeting;
use download_kernel::ed2k::kad::CallbackListener;
use tokio::time;

async fn verified(udp: &UdpSocket, l: &TcpListener, node: &Node) -> Contact {
    let (report, ()) = tokio::join!(node.bootstrap(deadline()), async {
        assert_eq!(recv(udp, node).await, [0xe4, 1]);
        let mut init = bootstrap(SEED, &[]);
        init[18..20].copy_from_slice(&tcp(l).port().to_le_bytes());
        send(udp, node, &init).await;
        let proof = challenge(udp, node, SEED).await;
        send(udp, node, &found(&proof, &[])).await;
        let req = recv(udp, node).await;
        assert_eq!(req, find(LOCAL, SEED));
        send(udp, node, &found(&req, &[])).await;
    });
    report.unwrap().closest[0]
}

fn key() -> Hash {
    wire_id(LOCAL.map(|b| !b))
}

async fn establish<'a>(
    track: &'a Tracking,
    node: &Node,
    l: &TcpListener,
    udp: &UdpSocket,
) -> (CallbackListener<'a>, TcpStream) {
    let via = verified(udp, l, node).await;
    let mut wrong = via;
    wrong.id = [1; 16];
    assert!(matches!(
        track.buddy(wrong, config(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    let (service, socket) = tokio::join!(
        track.buddy(via, config(), Instant::now() + Duration::from_secs(3600)),
        async {
            let mut expected = vec![0xe4, 0x51];
            expected.extend(key());
            expected.extend(wire_id(config().user_hash));
            expected.extend(4662u16.to_le_bytes());
            assert_eq!(recv(udp, node).await, expected);
            let mut response = vec![0xe4, 0x5a];
            response.extend(key());
            response.extend([2; 16]);
            response.extend(tcp(l).port().to_le_bytes());
            let mut bad = response.clone();
            bad[3] ^= 1;
            send(udp, node, &bad).await;
            send(udp, node, &response).await;
            let mut stream = timeout(common::TIME, incoming(l)).await.unwrap().unwrap();
            assert_eq!(read(&mut stream).await.1, 1);
            stream
                .write_all(&greeting(true, tcp(l).port(), address(udp).port(), 5))
                .await
                .unwrap();
            stream
        }
    );
    (service.unwrap(), socket)
}

fn invitation(id: Hash, file: Hash, ip: [u8; 4], port: u16) -> Vec<u8> {
    let mut body = id.to_vec();
    body.extend(wire_id(file));
    body.extend(ip.into_iter().rev());
    body.extend(port.to_le_bytes());
    packet(EXT, 0x99, &body)
}

#[tokio::test]
async fn buddy_checks_file_id_scope_and_revocation_before_issuing_an_offer() {
    let f = Fixture::new().await;
    let task = seed(&f, FILE).await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let track = node
        .track(&task, config().user_hash, local())
        .await
        .unwrap();
    let (mut service, mut s) = establish(&track, &node, &l, &udp).await;
    assert!(matches!(
        track.listen_callbacks(deadline()),
        Err(Ed2kError::Kernel(Error::Busy))
    ));
    let file = digest(FILE);
    let (published, ()) = tokio::join!(track.publish(deadline()), async {
        let find = recv(&udp, &node).await;
        assert_eq!(&find[..3], &[0xe4, 0x21, 4]);
        send(&udp, &node, &found(&find, &[])).await;
        let ad = recv(&udp, &node).await;
        assert_eq!(&ad[..2], &[0xe4, 0x44]);
        assert_eq!(&ad[2..18], &wire_id(file));
        assert_eq!(&ad[34..40], &[8, 9, 1, 0, 0xff, 3]);
        assert_eq!(&ad[40..48], &[3, 1, 0, 0xfb, 127, 0, 0, 1]);
        assert_eq!(&ad[52..54], &address(&udp).port().to_le_bytes());
        assert_eq!(&ad[54..60], &[2, 1, 0, 0xf8, 32, 0]);
        assert_eq!(&ad[60..92], hex::encode_upper(key()).as_bytes());
        let mut ack = vec![0xe4, 0x4b];
        ack.extend(wire_id(file));
        ack.push(1);
        send(&udp, &node, &ack).await;
    });
    assert_eq!(published.unwrap().responses, 1);
    let mut frames = invitation([0; 16], file, [127, 0, 0, 1], 4100);
    frames.extend(invitation(key(), [3; 16], [127, 0, 0, 1], 4101));
    frames.extend(invitation(key(), file, [10, 0, 0, 3], 4102));
    frames.extend(invitation(key(), file, [127, 0, 0, 1], 4103));
    frames.extend(packet(EXT, 0x9f, &[]));
    s.write_all(&frames).await.unwrap();
    let offer = service.next(deadline()).await.unwrap();
    assert_eq!(offer.address(), "127.0.0.1:4103".parse().unwrap());
    assert_eq!(offer.user(), None);
    assert_eq!(read(&mut s).await, (EXT, 0xa0, vec![]));
    assert_eq!(f.h.active().await.unwrap().uploads, 0);
    command(&f, Command::Sharing(task.id(), false)).await;
    assert_eq!(
        timeout(common::TIME, s.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    command(&f, Command::Sharing(task.id(), true)).await;
    assert!(matches!(
        service.next(deadline()).await,
        Err(Ed2kError::Cancelled)
    ));
    assert_eq!(
        offer.serve(config(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn pings_do_not_keep_a_silent_buddy_alive_or_discard_half_a_frame() {
    let f = Fixture::new().await;
    let task = seed(&f, FILE).await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let track = node
        .track(&task, config().user_hash, local())
        .await
        .unwrap();
    let (mut service, mut s) = establish(&track, &node, &l, &udp).await;
    let msg = invitation(key(), digest(FILE), [127, 0, 0, 1], 4300);
    s.write_all(&packet(EXT, 0x9f, &[])).await.unwrap();
    assert_eq!(read(&mut s).await, (EXT, 0xa0, vec![]));
    s.write_all(&msg[..11]).await.unwrap();
    async fn advance(seconds: u64) {
        time::pause();
        time::advance(Duration::from_secs(seconds)).await;
        tokio::task::yield_now().await;
        time::resume();
    }
    advance(601).await;
    assert_eq!(
        timeout(Duration::from_secs(2), read(&mut s)).await.unwrap(),
        (EXT, 0x9f, vec![])
    );
    s.write_all(&msg[11..]).await.unwrap();
    assert_eq!(
        service.next(deadline()).await.unwrap().address().port(),
        4300
    );
    advance(601).await;
    assert_eq!(
        timeout(Duration::from_secs(2), read(&mut s)).await.unwrap(),
        (EXT, 0x9f, vec![])
    );
    advance(601).await;
    assert_eq!(
        timeout(Duration::from_secs(2), read(&mut s)).await.unwrap(),
        (EXT, 0x9f, vec![])
    );
    advance(301).await;
    assert!(matches!(
        service.next(deadline()).await,
        Err(Ed2kError::Cancelled)
    ));
    assert_eq!(
        timeout(common::TIME, s.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(matches!(
        track.publish(deadline()).await,
        Err(Ed2kError::Capability)
    ));
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn obfuscated_buddy_control_never_lends_its_identity_to_a_forwarded_request() {
    use crate::obfuscation::{frame, request};
    use download_kernel::ed2k::PeerCrypt;
    use rc4::StreamCipher;
    let f = Fixture::new().await;
    let task = seed(&f, FILE).await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let track = node
        .track(&task, config().user_hash, local())
        .await
        .unwrap();
    let via = verified(&udp, &l, &node).await;
    let (service, (mut s, mut rx)) = tokio::join!(track.buddy(via, config(), deadline()), async {
        assert_eq!(recv(&udp, &node).await[1], 0x51);
        let mut data = vec![0xe4, 0x5a];
        data.extend(key());
        data.extend([2; 16]);
        data.extend(tcp(&l).port().to_le_bytes());
        data.push(7);
        send(&udp, &node, &data).await;
        let mut s = timeout(common::TIME, incoming(&l)).await.unwrap().unwrap();
        let (mut rx, mut tx) = request(&mut s, [2; 16]).await;
        let mut response = [0xc4, 0x6f, 0x5e, 0x83, 0, 0];
        tx.apply_keystream(&mut response);
        s.write_all(&response).await.unwrap();
        assert_eq!(frame(&mut s, &mut rx).await[5], 1);
        let mut reply = greeting(true, tcp(&l).port(), address(&udp).port(), 5);
        reply.extend(packet(EXT, 0x9f, &[]));
        reply.extend(invitation(key(), digest(FILE), [127, 0, 0, 1], 4103));
        tx.apply_keystream(&mut reply);
        s.write_all(&reply).await.unwrap();
        (s, rx)
    });
    let mut service = service.unwrap();
    assert_eq!(frame(&mut s, &mut rx).await, packet(EXT, 0xa0, &[]));
    let offer = service.next(deadline()).await.unwrap();
    assert_eq!(offer.user(), None);
    let before = f.h.network().usage().recent_dials;
    let cfg = Config {
        expected_user: None,
        crypt: PeerCrypt::Required,
        ..config()
    };
    assert_eq!(
        offer.serve(cfg, deadline()).await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(f.h.network().usage().recent_dials, before);
    drop(service);
    assert_eq!(
        timeout(common::TIME, s.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    node.shutdown().await;
    f.close().await;
}
