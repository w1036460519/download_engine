//! 用独立编码的 BEP 5 数据报验证收发，不调用内核中的 KRPC 编解码器。
use super::*;
use crate::control::throttle;
use crate::encoding::{bytes, dict, int};

const ID: [u8; 20] = [7; 20];
const TARGET: [u8; 20] = [21; 20];

#[path = "wire/rejected.rs"]
mod rejected;

fn addr(socket: &UdpSocket) -> SocketAddrV4 {
    match socket.local_addr().unwrap() {
        SocketAddr::V4(v4) => v4,
        _ => unreachable!(),
    }
}
fn take<'a>(packet: &'a [u8], prefix: &[u8], length: usize) -> &'a [u8] {
    let start = packet
        .windows(prefix.len())
        .position(|w| w == prefix)
        .unwrap()
        + prefix.len();
    &packet[start..start + length]
}
fn query(name: &[u8], args: &[(&[u8], Vec<u8>)]) -> Vec<u8> {
    let mut fields = vec![(b"id".as_slice(), bytes(&ID))];
    fields.extend_from_slice(args);
    dict(&[
        (b"a", dict(&fields)),
        (b"q", bytes(name)),
        (b"t", bytes(b"\0X")),
        (b"y", bytes(b"q")),
    ])
}
fn reply(tid: &[u8], id: &[u8], nodes: &[u8]) -> Vec<u8> {
    dict(&[
        (
            b"r",
            dict(&[
                (b"id", bytes(id)),
                (b"nodes", bytes(nodes)),
                (b"token", bytes(b"abc")),
            ]),
        ),
        (b"t", bytes(tid)),
        (b"y", bytes(b"r")),
    ])
}
async fn read(s: &UdpSocket) -> Vec<u8> {
    let mut data = [0; 1025];
    let n = timeout(TIME, s.recv(&mut data)).await.unwrap().unwrap();
    assert!(n <= 1024);
    data[..n].to_vec()
}
async fn silent(s: &UdpSocket) {
    assert!(
        timeout(Duration::from_millis(60), s.recv(&mut [0; 1025]))
            .await
            .is_err()
    );
}
async fn exchange(s: &UdpSocket, message: &[u8]) -> Vec<u8> {
    s.send(message).await.unwrap();
    let response = read(s).await;
    assert_eq!(take(&response, b"1:t2:", 2), b"\0X");
    response
}

#[tokio::test]
async fn announce_requires_live_target_token_and_implied_port_uses_datagram_source() {
    let f = Fixture::new().await;
    let client = node(&f, vec![], 6010).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    s.connect(client.local_addr()).await.unwrap();
    let ping = query(b"ping", &[]);
    let response = exchange(&s, &ping).await;
    let ours = take(&response, b"2:id20:", 20);
    assert_eq!(
        response,
        dict(&[
            (b"r", dict(&[(b"id", bytes(ours))])),
            (b"t", bytes(b"\0X")),
            (b"y", bytes(b"r"))
        ])
    );
    let get = query(b"get_peers", &[(b"info_hash", bytes(&TARGET))]);
    let result = exchange(&s, &get).await;
    let token = take(&result, b"5:token32:", 32);
    let announce = |target: &[u8], key: &[u8]| {
        query(
            b"announce_peer",
            &[
                (b"implied_port", int(1)),
                (b"info_hash", bytes(target)),
                (b"port", int(1)),
                (b"token", bytes(key)),
            ],
        )
    };
    let invalid = b"d1:eli203e13:Invalid tokene1:t2:\0X1:y1:ee";
    assert_eq!(exchange(&s, &announce(&ID, token)).await, invalid);
    assert_eq!(exchange(&s, &announce(&TARGET, b"abc")).await, invalid);
    assert!(
        exchange(&s, &get)
            .await
            .windows(8)
            .any(|w| w == b"5:nodes0")
    );
    let registration = announce(&TARGET, token);
    assert_eq!(exchange(&s, &registration).await, response);
    let values = exchange(&s, &get).await;
    let mut expected = Ipv4Addr::LOCALHOST.octets().to_vec();
    expected.extend(addr(&s).port().to_be_bytes());
    assert_eq!(take(&values, b"6:valuesl6:", 6), expected);
    assert!(client.contacts().unwrap().is_empty());
    jump(601).await;
    assert_eq!(exchange(&s, &registration).await, invalid);
    jump(1200).await;
    assert!(
        exchange(&s, &get)
            .await
            .windows(8)
            .any(|w| w == b"5:nodes0")
    );
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn malformed_packets_and_protocol_pause_receive_no_answer() {
    let f = Fixture::new().await;
    let client = node(&f, vec![], 6010).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    s.connect(client.local_addr()).await.unwrap();
    let ping = query(b"ping", &[]);
    let mut extra = ping.clone();
    extra.push(0);
    for message in [
        extra,
        query(b"ping", &[(b"id", bytes(&ID))]),
        query(&[b'x'; 1024], &[]),
    ] {
        s.send(&message).await.unwrap();
    }
    silent(&s).await;
    assert_eq!(
        exchange(&s, &query(b"unknown", &[])).await,
        b"d1:eli204e14:Method unknowne1:t2:\0X1:y1:ee"
    );
    command(&f, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    s.send(&ping).await.unwrap();
    silent(&s).await;
    command(&f, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    assert!(exchange(&s, &ping).await.ends_with(b"1:y1:re"));
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn stopping_sharing_cancels_queued_announce_before_udp_send() {
    let f = Fixture::new().await;
    let seed = mse::seed(&f, &mse::content()).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    let client = node(&f, vec![addr(&s)], 6010).await;
    s.connect(client.local_addr()).await.unwrap();
    let mut session = client.session(&seed, Swarm::V1).unwrap();
    let work = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    let find = read(&s).await;
    assert_eq!(take(&find, b"1:q9:", 9), b"find_node");
    s.send(&reply(take(&find, b"1:t8:", 8), &ID, &[]))
        .await
        .unwrap();
    let get = read(&s).await;
    assert_eq!(take(&get, b"1:q9:", 9), b"get_peers");
    throttle(&f, Upload).await;
    let bw = f.h.bandwidth();
    s.send(&reply(take(&get, b"1:t8:", 8), &ID, &[]))
        .await
        .unwrap();
    timeout(TIME, async {
        while bw.control_usage(Upload).waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    command(&f, Command::Sharing(seed.id(), false)).await;
    assert_eq!(
        timeout(TIME, work).await.unwrap().unwrap().err(),
        Some(Failure::Closed)
    );
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    assert_eq!(f.h.network().usage().discoveries, 0);
    jump(1025).await;
    silent(&s).await;
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn wrong_source_transaction_and_identity_cannot_admit_filtered_or_self_referrals() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    let other = UdpSocket::bind(local()).await.unwrap();
    let blocked = UdpSocket::bind(local()).await.unwrap();
    let mut cfg = settings(vec![addr(&s)], 6010);
    let deny = blocked.local_addr().unwrap();
    cfg.node = Arc::new(move |a| a.ip().is_loopback() && a != deny);
    let client = Node::bind(&f.h, local(), cfg).await.unwrap();
    s.connect(client.local_addr()).await.unwrap();
    other.connect(client.local_addr()).await.unwrap();
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let work = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    let find = read(&s).await;
    let ours = take(&find, b"2:id20:", 20);
    let tid = take(&find, b"1:t8:", 8);
    let mut bogus = tid.to_vec();
    bogus[0] ^= 1;
    other.send(&reply(tid, &ID, &[])).await.unwrap();
    s.send(&reply(&bogus, &ID, &[])).await.unwrap();
    s.send(&reply(tid, ours, &[])).await.unwrap();
    silent(&s).await;
    assert!(client.contacts().unwrap().is_empty());
    let mut nodes = Vec::new();
    for (id, ip, port) in [
        (ours, Ipv4Addr::LOCALHOST, addr(&other).port()),
        (&[5; 20], Ipv4Addr::LOCALHOST, addr(&blocked).port()),
        (&[6; 20], Ipv4Addr::LOCALHOST, 0),
    ] {
        nodes.extend(id);
        nodes.extend(ip.octets());
        nodes.extend(port.to_be_bytes());
    }
    s.send(&reply(tid, &ID, &nodes)).await.unwrap();
    let get = read(&s).await;
    let tid = take(&get, b"1:t8:", 8);
    s.send(&reply(tid, &[9; 20], &[])).await.unwrap();
    s.send(&reply(tid, &ID, &[])).await.unwrap();
    let report = work.await.unwrap().unwrap();
    assert_eq!((report.responses, report.announced), (1, 0));
    assert_eq!(client.contacts().unwrap(), vec![addr(&s)]);
    assert_eq!(f.h.network().usage().recent_dials, 2);
    silent(&other).await;
    silent(&blocked).await;
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn two_timeouts_during_local_receive_throttling_do_not_evict_a_verified_node() {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    let client = node(&f, vec![addr(&s)], 6010).await;
    s.connect(client.local_addr()).await.unwrap();
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let first = tokio::spawn(async move {
        let result = session.next(Instant::now() + TIME).await;
        assert_eq!(result.err(), Some(Failure::NoRoute));
        session
    });
    let find = read(&s).await;
    s.send(&reply(take(&find, b"1:t8:", 8), &ID, &[]))
        .await
        .unwrap();
    let get = read(&s).await;
    throttle(&f, Down).await;
    s.send(&reply(take(&get, b"1:t8:", 8), &ID, &[]))
        .await
        .unwrap();
    timeout(TIME, async {
        while f.h.bandwidth().control_usage(Down).waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    jump(6).await;
    let mut session = timeout(TIME, first).await.unwrap().unwrap();
    jump(16).await;
    let second = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    let get = read(&s).await;
    assert_eq!(take(&get, b"1:q9:", 9), b"get_peers");
    jump(6).await;
    let retry = read(&s).await;
    assert_eq!(take(&retry, b"1:q9:", 9), b"find_node");
    assert_eq!(client.contacts().unwrap(), vec![addr(&s)]);
    timeout(TIME, client.shutdown()).await.unwrap();
    assert_eq!(second.await.unwrap().err(), Some(Failure::Closed));
    assert_eq!(f.h.bandwidth().control_usage(Down).waiting, 0);
    f.close().await;
}
