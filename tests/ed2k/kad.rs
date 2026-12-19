//! 独立拼接 Kad2 报文。各测试使用自己的本机 UDP 端口，不依赖 Server 或公网节点。
#[path = "kad/files.rs"]
mod files;
#[path = "kad/management.rs"]
mod management;
#[path = "kad/probes.rs"]
mod probes;
use super::*;
use download_kernel::{
    Protocol,
    ed2k::kad::{Contact, Node, Settings},
    network::{NetworkError, Policy, Proxy},
};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};
use tokio::net::UdpSocket;

const LOCAL: [u8; 16] = *b"my-kad-test-node";
const TARGET: [u8; 16] = *b"find-this-target";
const SEED: [u8; 16] = *b"bootstrap-node-1";
const NEAR: [u8; 16] = *b"find-this-targeu";

fn listen() -> SocketAddrV4 {
    "127.0.0.1:0".parse().unwrap()
}
fn address(socket: &UdpSocket) -> SocketAddrV4 {
    let SocketAddr::V4(addr) = socket.local_addr().unwrap() else {
        unreachable!()
    };
    addr
}
fn config_for(id: [u8; 16], bootstrap: Vec<SocketAddrV4>) -> Settings {
    Settings {
        id,
        tcp_port: 4662.try_into().unwrap(),
        bootstrap,
        allow: Arc::new(|addr| addr.ip().is_loopback()),
    }
}
async fn bind(f: &Fixture, bootstrap: Vec<SocketAddrV4>) -> Node {
    Node::bind(&f.h, listen(), config_for(LOCAL, bootstrap))
        .await
        .unwrap()
}
fn deadline() -> Instant {
    Instant::now() + common::TIME
}
async fn recv(socket: &UdpSocket, node: &Node) -> Vec<u8> {
    let mut bytes = [0; 1100];
    let (n, from) = timeout(common::TIME, socket.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(from, SocketAddr::V4(node.local_addr()));
    bytes[..n].to_vec()
}
async fn send(socket: &UdpSocket, node: &Node, bytes: &[u8]) {
    assert_eq!(
        socket.send_to(bytes, node.local_addr()).await.unwrap(),
        bytes.len()
    );
}
fn wire_id(id: [u8; 16]) -> [u8; 16] {
    std::array::from_fn(|i| id[i ^ 3])
}
fn entry(id: [u8; 16], address: SocketAddrV4) -> Contact {
    Contact {
        id,
        address,
        tcp_port: 4662,
        version: 5,
    }
}
fn identity(op: u8, id: [u8; 16]) -> Vec<u8> {
    let mut out = vec![0xe4, op];
    out.extend(wire_id(id));
    out.extend([0x36, 0x12, 5]);
    out
}
fn rows(out: &mut Vec<u8>, contacts: &[Contact]) {
    for n in contacts {
        out.extend(wire_id(n.id));
        out.extend(n.address.ip().octets().into_iter().rev());
        out.extend(n.address.port().to_le_bytes());
        out.extend(n.tcp_port.to_le_bytes());
        out.push(n.version);
    }
}
fn bootstrap(id: [u8; 16], contacts: &[Contact]) -> Vec<u8> {
    let mut out = identity(9, id);
    out.extend((contacts.len() as u16).to_le_bytes());
    rows(&mut out, contacts);
    out
}
fn found(query: &[u8], contacts: &[Contact]) -> Vec<u8> {
    let mut out = vec![0xe4, 0x29];
    out.extend(&query[3..19]);
    out.push(contacts.len() as u8);
    rows(&mut out, contacts);
    out
}
fn find(target: [u8; 16], receiver: [u8; 16]) -> Vec<u8> {
    let mut out = vec![0xe4, 0x21, 11];
    out.extend(wire_id(target));
    out.extend(wire_id(receiver));
    out
}
async fn challenge(socket: &UdpSocket, node: &Node, id: [u8; 16]) -> Vec<u8> {
    let packet = recv(socket, node).await;
    assert_eq!(&packet[..3], &[0xe4, 0x21, 2]);
    assert_ne!(&packet[3..19], &[0; 16]);
    assert_ne!(&packet[3..19], &wire_id(TARGET));
    assert_eq!(&packet[19..], &wire_id(id));
    packet
}
async fn command(f: &Fixture, command: Command) {
    timeout(common::TIME, f.h.submit(command).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn follows_only_valid_referrals_and_checks_endpoint_target_and_count() {
    let f = Fixture::new().await;
    let seed = UdpSocket::bind(listen()).await.unwrap();
    let near = UdpSocket::bind(listen()).await.unwrap();
    let other = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&seed); 2]).await;
    let first = entry(SEED, address(&seed));
    let second = entry(NEAR, address(&near));
    let invalid = entry([9; 16], address(&other));
    let responder = async {
        assert_eq!(recv(&seed, &node).await, [0xe4, 1]);
        let mut truncated = bootstrap([4; 16], &[invalid]);
        truncated.pop();
        send(&seed, &node, &truncated).await;
        let list = [
            second,
            second,
            entry(LOCAL, address(&other)),
            entry([0; 16], address(&other)),
            Contact {
                version: 1,
                ..invalid
            },
            Contact {
                tcp_port: 0,
                ..invalid
            },
            entry([1; 16], "127.0.0.1:53".parse().unwrap()),
            entry([2; 16], "192.0.2.1:4672".parse().unwrap()),
        ];
        send(&seed, &node, &bootstrap(SEED, &list)).await;
        let proof = challenge(&seed, &node, SEED).await;
        assert!(node.contacts().unwrap().is_empty());
        send(&seed, &node, &found(&proof, &[invalid])).await;
        let req = recv(&seed, &node).await;
        assert_eq!(req, find(TARGET, SEED));
        send(&seed, &node, &found(&req, &[first])).await;
        let proof = challenge(&near, &node, NEAR).await;
        assert_eq!(node.contacts().unwrap(), [first]);
        let mut wrong = found(&proof, &[]);
        wrong[2] ^= 1;
        send(&near, &node, &wrong).await;
        send(&other, &node, &found(&proof, &[])).await;
        send(&near, &node, &found(&proof, &[first, first, first])).await;
        assert!(
            timeout(Duration::from_millis(40), near.recv_from(&mut [0; 64]))
                .await
                .is_err()
        );
        send(&near, &node, &found(&proof, &[])).await;
        let req = recv(&near, &node).await;
        assert_eq!(req, find(TARGET, NEAR));
        let conflict = entry(SEED, address(&other));
        send(&near, &node, &found(&req, &[conflict, first, second])).await;
    };
    let (result, ()) = tokio::join!(node.lookup(TARGET, deadline()), responder);
    let report = result.unwrap();
    assert_eq!(report.closest, [second, first]);
    assert_eq!((report.requests, report.timeouts), (5, 0));
    assert_eq!(node.contacts().unwrap().len(), 2);
    assert_eq!(f.h.network().usage().kad_queries, 0);
    assert_eq!(f.h.network().usage().recent_dials, 5);
    let bw = f.h.bandwidth();
    assert_eq!(bw.control_usage(Upload).bytes.transferred, 2 + 4 * 35);
    assert_eq!(bw.control_usage(Down).messages.transferred, 9);
    assert_eq!(bw.usage(Scope::Combined).transferred, 0);
    assert!(other.try_recv_from(&mut [0; 64]).is_err());
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn independent_nodes_bootstrap_without_server_and_answer_wire_requests() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let server = Node::bind(&a.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let node = bind(&b, vec![server.local_addr()]).await;
    let report = node.bootstrap(deadline()).await.unwrap();
    assert_eq!(report.closest, [entry(SEED, server.local_addr())]);
    assert_eq!(report.requests, 3);
    assert_eq!(node.lookup(TARGET, deadline()).await.unwrap().requests, 1);
    assert!(server.contacts().unwrap().is_empty());
    assert!(!a.h.network().usage().ed2k_server && !b.h.network().usage().ed2k_server);
    let caller = UdpSocket::bind(listen()).await.unwrap();
    send(&caller, &node, &[0xe4, 1]).await;
    assert_eq!(recv(&caller, &node).await, bootstrap(LOCAL, &[]));
    let mut hello = identity(0x11, NEAR);
    hello.push(0);
    send(&caller, &node, &hello).await;
    let mut expected = identity(0x19, LOCAL);
    expected.push(0);
    assert_eq!(recv(&caller, &node).await, expected);
    send(&caller, &node, &find(TARGET, NEAR)).await;
    let req = find(TARGET, LOCAL);
    send(&caller, &node, &req).await;
    assert_eq!(recv(&caller, &node).await, found(&req, &report.closest));
    send(&caller, &node, &[0xe4, 0x60]).await;
    let [lo, hi] = address(&caller).port().to_le_bytes();
    assert_eq!(recv(&caller, &node).await, [0xe4, 0x61, lo, hi]);
    assert_eq!(node.contacts().unwrap(), report.closest);
    assert_eq!(b.h.network().usage().recent_dials, 4);
    node.shutdown().await;
    server.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn rejects_bad_settings_and_never_dials_without_an_allowed_route() {
    let f = Fixture::new().await;
    for bad in [
        config_for([0; 16], vec![]),
        config_for(LOCAL, vec!["127.0.0.1:53".parse().unwrap()]),
        config_for(LOCAL, vec!["224.0.0.1:1234".parse().unwrap()]),
        config_for(LOCAL, vec!["127.0.0.1:1234".parse().unwrap(); 65]),
    ] {
        assert!(matches!(
            Node::bind(&f.h, listen(), bad).await,
            Err(Ed2kError::Kernel(Error::InvalidInput))
        ));
        assert!(!f.h.network().usage().kad_bound);
    }
    let node = bind(&f, vec!["192.0.2.1:4444".parse().unwrap()]).await;
    assert_eq!(
        node.lookup([0; 16], deadline()).await.unwrap_err(),
        Ed2kError::Kernel(Error::InvalidInput)
    );
    assert_eq!(
        node.bootstrap(Instant::now()).await.unwrap_err(),
        Ed2kError::Timeout
    );
    assert_eq!(
        node.bootstrap(deadline()).await.unwrap_err(),
        Ed2kError::NoRoute
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn one_silent_seed_does_not_block_another_and_queries_have_a_bound() {
    let f = Fixture::new().await;
    let mut seeds = Vec::new();
    for _ in 0..4 {
        seeds.push(UdpSocket::bind(listen()).await.unwrap());
    }
    let node = bind(&f, seeds.iter().map(address).collect()).await;
    let other = node.clone();
    let job = tokio::spawn(async move { other.bootstrap(deadline()).await });
    for seed in &seeds[..3] {
        assert_eq!(recv(seed, &node).await, [0xe4, 1]);
    }
    assert_eq!(f.h.network().usage().kad_queries, 3);
    let fast = &seeds[1];
    send(fast, &node, &bootstrap(SEED, &[])).await;
    let query = challenge(fast, &node, SEED).await;
    send(fast, &node, &found(&query, &[])).await;
    let query = recv(fast, &node).await;
    assert_eq!(query, find(LOCAL, SEED));
    send(fast, &node, &found(&query, &[])).await;
    timeout(common::TIME, async {
        while node.contacts().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    let report = job.await.unwrap().unwrap();
    tokio::time::resume();
    assert_eq!(report.closest, [entry(SEED, address(fast))]);
    assert_eq!((report.requests, report.timeouts), (5, 2));
    assert!(seeds[3].try_recv_from(&mut [0; 64]).is_err());
    assert_eq!(f.h.network().usage().kad_queries, 0);
    node.shutdown().await;
    f.close().await;
}
