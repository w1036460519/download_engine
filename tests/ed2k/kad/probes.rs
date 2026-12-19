//! 回环见证节点只按线格式收发，不调用内核里的混淆、Hello 或探测实现。
use super::*;
use download_kernel::ed2k::kad::{Reachability, Status};
use md5::{Digest, Md5};
use rc4::{KeyInit, Rc4, StreamCipher};
#[path = "probes/lifecycle.rs"]
mod lifecycle;

const KEY: u32 = 0x713f5a21;
const UNKNOWN: Reachability = Reachability {
    tcp: Status::Unknown,
    udp: Status::Unknown,
};

fn crypt(buf: &mut [u8], material: &[u8]) {
    let hash = Md5::digest([material, &buf[1..3]].concat());
    Rc4::new_from_slice(&hash)
        .unwrap()
        .apply_keystream(&mut buf[3..]);
}

fn number(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().unwrap())
}

fn seal(payload: &[u8], by_id: bool, receiver: u32) -> Vec<u8> {
    let mut out = vec![
        if by_id { 0x40 } else { 0x42 },
        1,
        2,
        0xc1,
        0x2e,
        0x5f,
        0x39,
        0,
    ];
    out.extend(receiver.to_le_bytes());
    out.extend(KEY.to_le_bytes());
    out.extend(payload);
    if by_id {
        crypt(&mut out, &wire_id(LOCAL));
    } else {
        crypt(&mut out, &receiver.to_le_bytes());
    }
    out
}

async fn open(s: &UdpSocket, node: &Node, by_id: bool, receiver: u32) -> (u32, Vec<u8>) {
    let mut data = recv(s, node).await;
    assert_eq!(data[0] & 3, if by_id { 0 } else { 2 });
    if by_id {
        crypt(&mut data, &wire_id(SEED));
    } else {
        crypt(&mut data, &receiver.to_le_bytes());
    }
    assert_eq!(&data[3..8], &[0xc1, 0x2e, 0x5f, 0x39, 0]);
    assert_eq!(number(&data[8..12]), receiver);
    let key = number(&data[12..16]);
    assert_ne!(key, 0);
    (key, data[16..].to_vec())
}

pub(super) fn tcp(listener: &TcpListener) -> SocketAddrV4 {
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    addr
}

pub(super) fn greeting(answer: bool, tcp: u16, udp: u16, version: u8) -> Vec<u8> {
    let mut data = if answer { vec![] } else { vec![16] };
    data.extend([2; 16]);
    data.extend(0u32.to_le_bytes());
    data.extend(tcp.to_le_bytes());
    data.extend(2u32.to_le_bytes());
    data.extend([3, 1, 0, 0xf9, 0, 0]);
    data.extend(udp.to_le_bytes());
    data.extend([3, 1, 0, 0xfe, 0x10 | version, 0, 0, 0]);
    data.extend([0; 6]);
    packet(BASE, if answer { 0x4c } else { 1 }, &data)
}

async fn bootstrap_modern(node: &Node, s: &UdpSocket) -> Contact {
    let peer = Contact {
        version: 8,
        ..entry(SEED, address(s))
    };
    let witness = async {
        assert_eq!(recv(s, node).await, [0xe4, 1]);
        let mut answer = bootstrap(SEED, &[]);
        answer[20] = 8;
        send(s, node, &answer).await;
        let (key, challenge) = open(s, node, true, 0).await;
        assert_eq!(&challenge[..3], &[0xe4, 0x21, 2]);
        assert_eq!(&challenge[19..], &wire_id(SEED));
        let response = found(&challenge, &[]);
        // 同一目标的明文和错误校验值不得完成混淆请求。
        send(s, node, &response).await;
        send(s, node, &seal(&response, true, u32::MAX)).await;
        send(s, node, &seal(&response, true, 0)).await;
        send(s, node, &seal(&response, false, key)).await;
        let (again, query) = open(s, node, true, KEY).await;
        assert_eq!(again, key);
        assert_eq!(query, find(TARGET, SEED));
        send(s, node, &seal(&found(&query, &[]), false, key)).await;
    };
    let (report, ()) = tokio::join!(node.lookup(TARGET, deadline()), witness);
    assert_eq!(report.unwrap().closest, [peer]);
    assert_eq!(node.contacts().unwrap(), [peer]);
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    peer
}

#[tokio::test]
async fn cold_start_verifies_modern_peers_and_charges_the_full_envelope() {
    let f = Fixture::new().await;
    let s = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&s)]).await;
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    bootstrap_modern(&node, &s).await;
    let bw = f.h.bandwidth();
    assert_eq!(
        bw.control_usage(Upload).bytes.transferred,
        2 + 2 * (35 + 16)
    );
    assert_eq!(
        bw.control_usage(Down).bytes.transferred,
        23 + 19 + 4 * (19 + 16)
    );
    assert_eq!(bw.usage(Scope::Combined).transferred, 0);
    let l = TcpListener::bind(listen()).await.unwrap();
    assert_eq!(
        node.check_udp(tcp(&l), config(), None, deadline())
            .await
            .unwrap_err(),
        Ed2kError::Capability
    );
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn initial_and_verified_ping_get_protected_pong_but_wrong_receiver_gets_nothing() {
    let f = Fixture::new().await;
    let node = bind(&f, vec![]).await;
    let s = UdpSocket::bind(listen()).await.unwrap();
    let mut pong = vec![0xe4, 0x61];
    pong.extend(address(&s).port().to_le_bytes());
    send(&s, &node, &seal(&[0xe4, 0x60], true, 0)).await;
    let (key, payload) = open(&s, &node, false, KEY).await;
    assert_eq!(payload, pong);
    send(&s, &node, &seal(&[0xe4, 0x60], true, u32::MAX)).await;
    send(&s, &node, &seal(&[0xe4, 1], false, key)).await;
    let (same, payload) = open(&s, &node, false, KEY).await;
    assert_eq!(same, key);
    assert_eq!(payload, bootstrap(LOCAL, &[]));
    assert!(node.contacts().unwrap().is_empty());
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    node.shutdown().await;
    f.close().await;
}

async fn callback(legacy: bool, bad_hello: bool) {
    let f = Fixture::new().await;
    let s = UdpSocket::bind(listen()).await.unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let mut settings = config_for(LOCAL, vec![address(&s)]);
    settings.tcp_port = tcp(&l).port().try_into().unwrap();
    let me = Config {
        port: settings.tcp_port,
        user_hash: *b"ed2k-publisher!!",
        ..config()
    };
    let node = Node::bind(&f.h, listen(), settings).await.unwrap();
    let peer = bootstrap_modern(&node, &s).await;
    let task = seed(&f, b"wire").await;
    let track = node
        .track(&task, me.user_hash, Arc::new(|a| a.ip().is_loopback()))
        .await
        .unwrap();
    assert!(matches!(
        track.publish(deadline()).await,
        Err(Ed2kError::Capability)
    ));
    let witness = async {
        let (ticket, request) = open(&s, &node, false, KEY).await;
        assert_eq!(&request[..2], &[0xe4, 0x53]);
        assert_eq!(&request[2..4], &me.port.get().to_le_bytes());
        assert_eq!(&request[4..20], &wire_id(me.user_hash));
        assert_eq!(&request[20..], &[1]);
        // 报告本机地址和一个早到的确认不能证明 TCP 可以接入。
        send(&s, &node, &[0xe4, 0x59]).await;
        send(&s, &node, &[0xe4, 0x58, 5, 4, 3, 2]).await;
        send(&s, &node, &seal(&[0xe4, 0x58, 1, 0, 0, 127], false, ticket)).await;
        timeout(common::TIME, async {
            while f.h.network().usage().kad_queries != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(node.reachability().unwrap().tcp, Status::Checking);
        let wrong = TcpListener::bind(listen()).await.unwrap();
        let _other = TcpStream::connect(tcp(&wrong)).await.unwrap();
        assert!(
            node.accept_tcp_check(wrong.accept().await.unwrap().0)
                .is_err()
        );
        let mut socket = TcpStream::connect(tcp(&l)).await.unwrap();
        node.accept_tcp_check(l.accept().await.unwrap().0).unwrap();
        let port = if bad_hello { 0 } else { address(&s).port() };
        socket
            .write_all(&greeting(false, 4662, port, 8))
            .await
            .unwrap();
        let (p, op, hello) = read(&mut socket).await;
        assert_eq!((p, op), (BASE, 0x4c));
        assert_eq!(hello[..16], me.user_hash);
        assert!(
            hello
                .windows(8)
                .any(|w| w == [3, 1, 0, 0xfe, 0x95, 0, 0, 0])
        );
        if !bad_hello {
            assert_eq!(node.reachability().unwrap().tcp, Status::Checking);
            if legacy {
                socket.shutdown().await.unwrap();
                send(&s, &node, &[0xe4, 0x59]).await;
            } else {
                socket.write_all(&packet(EXT, 0xa8, &[])).await.unwrap();
            }
        }
    };
    let (result, ()) = tokio::join!(node.check_tcp(peer, me, deadline()), witness);
    if bad_hello {
        assert_eq!(result.unwrap_err(), Ed2kError::Handshake);
        assert_eq!(node.reachability().unwrap().tcp, Status::Inconclusive);
        assert!(matches!(
            track.publish(deadline()).await,
            Err(Ed2kError::Capability)
        ));
    } else {
        let evidence = result.unwrap();
        assert_eq!(evidence.observed_ip, Some(std::net::Ipv4Addr::LOCALHOST));
        assert_eq!(evidence.port, me.port.get());
        assert_eq!(
            node.reachability().unwrap(),
            Reachability {
                tcp: Status::Reachable(evidence),
                ..UNKNOWN
            }
        );
        assert!(matches!(
            node.check_tcp(peer, me, deadline()).await,
            Err(Ed2kError::Network(NetworkError::RetryAt(_)))
        ));
        // TCP 实证只开启同一用户和地址范围的发布。UDP 发布也需校验，不能用明文抢答。
        let publisher = async {
            let target = digest(b"wire");
            let (key, query) = open(&s, &node, true, KEY).await;
            let mut expected = find(target, SEED);
            expected[2] = 4;
            assert_eq!(query, expected);
            send(&s, &node, &seal(&found(&query, &[]), false, key)).await;
            let (key, offer) = open(&s, &node, true, KEY).await;
            assert_eq!(
                offer,
                files::packets::publication(target, me.port.get(), node.local_addr().port(), 4)
            );
            let mut ack = vec![0xe4, 0x4b];
            ack.extend(wire_id(target));
            ack.push(20);
            send(&s, &node, &ack).await;
            *ack.last_mut().unwrap() = 45;
            send(&s, &node, &seal(&ack, false, key)).await;
        };
        let (published, ()) = tokio::join!(track.publish(deadline()), publisher);
        assert_eq!(published.unwrap().highest_load, Some(45));
    }
    let _ordinary = TcpStream::connect(tcp(&l)).await.unwrap();
    assert!(node.accept_tcp_check(l.accept().await.unwrap().0).is_err());
    assert_eq!(f.h.network().usage().inbound, 0);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn actual_tcp_callback_accepts_both_ack_transports_and_requires_matching_hello() {
    callback(true, false).await;
    callback(false, false).await;
    callback(true, true).await;
}

pub(super) async fn udp_request(l: &TcpListener, s: &UdpSocket, node: &Node, external: u16) -> u32 {
    let (mut socket, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
    let (p, op, hello) = read(&mut socket).await;
    assert_eq!((p, op), (BASE, 1));
    let port = node.local_addr().port();
    let [lo, hi] = port.to_le_bytes();
    assert!(hello.windows(8).any(|w| w == [3, 1, 0, 0xf9, 0, 0, lo, hi]));
    socket
        .write_all(&greeting(true, tcp(l).port(), address(s).port(), 6))
        .await
        .unwrap();
    let (p, op, req) = read(&mut socket).await;
    assert_eq!((p, op, req.len()), (EXT, 0xa7, 8));
    assert_eq!(req[..2], port.to_le_bytes());
    assert_eq!(req[2..4], external.to_le_bytes());
    let key = number(&req[4..]);
    assert_ne!(key, 0);
    key
}

pub(super) fn checked(key: u32, error: u8, port: u16) -> Vec<u8> {
    let [lo, hi] = port.to_le_bytes();
    seal(&[0xe4, 0x62, error, lo, hi], false, key)
}

#[tokio::test]
async fn udp_uses_independent_tcp_and_checks_port_witness_and_current_ticket() {
    let f = Fixture::new().await;
    let node = bind(&f, vec![]).await;
    let l = TcpListener::bind(listen()).await.unwrap();
    let s = UdpSocket::bind(listen()).await.unwrap();
    let other = UdpSocket::bind(listen()).await.unwrap();
    let external = 26731u16;
    let port = node.local_addr().port();
    let helper = async {
        let ticket = udp_request(&l, &s, &node, external).await;
        assert_eq!(node.reachability().unwrap().udp, Status::Checking);
        assert_eq!(
            node.check_udp(tcp(&l), config(), None, deadline())
                .await
                .unwrap_err(),
            Ed2kError::Kernel(Error::Busy)
        );
        assert_eq!(f.h.network().usage().dialing, 0);
        let [lo, hi] = port.to_le_bytes();
        send(&s, &node, &[0xe4, 0x62, 0, lo, hi]).await;
        send(&other, &node, &checked(ticket, 0, port)).await;
        send(&s, &node, &checked(ticket, 0, 1)).await;
        send(&s, &node, &checked(ticket ^ 1, 0, port)).await;
        send(&s, &node, &checked(ticket, 0, external)).await;
        ticket
    };
    let (result, old) = tokio::join!(
        node.check_udp(tcp(&l), config(), external.try_into().ok(), deadline()),
        helper
    );
    let observation = result.unwrap();
    assert_eq!(
        (observation.port, observation.observed_ip),
        (external, None)
    );
    assert_eq!(
        node.reachability().unwrap(),
        Reachability {
            udp: Status::Reachable(observation),
            ..UNKNOWN
        }
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1801)).await;
    tokio::time::resume();
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    let biased = async {
        let ticket = udp_request(&l, &s, &node, 0).await;
        send(&s, &node, &checked(old, 0, port)).await;
        send(&s, &node, &checked(ticket, 1, port)).await;
    };
    let (result, ()) = tokio::join!(node.check_udp(tcp(&l), config(), None, deadline()), biased);
    assert_eq!(result.unwrap_err(), Ed2kError::Capability);
    assert_eq!(node.reachability().unwrap().udp, Status::Inconclusive);
    node.shutdown().await;
    f.close().await;
}
