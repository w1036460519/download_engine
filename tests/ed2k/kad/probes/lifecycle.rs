//! 主动探测和普通发现共用网络授权。验证取消回执、网络切换、端点策略和确认超时。
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_drains_the_dial_and_network_change_discards_old_udp_results() {
    let f = Fixture::new().await;
    let node = bind(&f, vec![]).await;
    let l = TcpListener::bind(listen()).await.unwrap();
    let s = UdpSocket::bind(listen()).await.unwrap();
    let net = f.h.network();
    let protocol = Target::Protocol(Protocol::Ed2k);
    let pause = async {
        let (mut socket, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut socket).await.1, 1);
        assert_eq!(net.usage().dialing, 1);
        command(&f, Command::Pause(protocol)).await;
        assert_eq!(net.usage().dialing, 0);
        assert_eq!(node.reachability().unwrap().udp, Status::Inconclusive);
    };
    let (r, ()) = tokio::join!(node.check_udp(tcp(&l), config(), None, deadline()), pause);
    assert_eq!(r.unwrap_err(), Ed2kError::Cancelled);
    assert_eq!(
        node.check_udp(tcp(&l), config(), None, deadline())
            .await
            .unwrap_err(),
        Ed2kError::Network(NetworkError::Policy)
    );
    command(&f, Command::Resume(protocol)).await;
    let change = async {
        let ticket = udp_request(&l, &s, &node, 0).await;
        net.network_changed().unwrap();
        ticket
    };
    let (r, ticket) = tokio::join!(node.check_udp(tcp(&l), config(), None, deadline()), change);
    assert_eq!(r.unwrap_err(), Ed2kError::Cancelled);
    assert_eq!(node.reachability().unwrap_err(), Ed2kError::Cancelled);
    let addr = node.local_addr();
    node.shutdown().await;
    let fresh = Node::bind(&f.h, addr, config_for(LOCAL, vec![]))
        .await
        .unwrap();
    send(&s, &fresh, &checked(ticket, 0, addr.port())).await;
    send(&s, &fresh, &[0xe4, 0x59]).await;
    send(&s, &fresh, &[0xe4, 0x60]).await;
    assert_eq!(recv(&s, &fresh).await[1], 0x61);
    assert_eq!(fresh.reachability().unwrap(), UNKNOWN);
    fresh.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn no_callback_times_out_without_trusting_the_observed_address_or_late_ack() {
    let f = Fixture::new().await;
    let s = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&s)]).await;
    let peer = Contact {
        version: 8,
        ..entry(SEED, address(&s))
    };
    assert_eq!(
        node.check_tcp(peer, config(), deadline())
            .await
            .unwrap_err(),
        Ed2kError::Capability
    );
    assert_eq!(node.reachability().unwrap(), UNKNOWN);
    bootstrap_modern(&node, &s).await;
    let report_only = async {
        let (ticket, _) = open(&s, &node, false, KEY).await;
        send(&s, &node, &seal(&[0xe4, 0x58, 1, 0, 0, 127], false, ticket)).await;
        send(&s, &node, &[0xe4, 0x59]).await;
        ticket
    };
    let until = Instant::now() + Duration::from_millis(300);
    let (r, ticket) = tokio::join!(node.check_tcp(peer, config(), until), report_only);
    assert_eq!(r.unwrap_err(), Ed2kError::Timeout);
    assert_eq!(f.h.network().usage().kad_queries, 0);
    send(&s, &node, &seal(&[0xe4, 0x58, 1, 0, 0, 127], false, ticket)).await;
    send(&s, &node, &[0xe4, 0x59]).await;
    send(&s, &node, &[0xe4, 0x60]).await;
    assert_eq!(recv(&s, &node).await[1], 0x61);
    assert_eq!(
        node.reachability().unwrap(),
        Reachability {
            tcp: Status::Inconclusive,
            ..UNKNOWN
        }
    );
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn probe_cannot_borrow_callback_reserve_bypass_policy_or_switch_user() {
    let f = Fixture::new().await;
    let net = f.h.network();
    let mut limits = common::limits();
    limits.connections = 2;
    limits.inbound = 2;
    limits.callback_reserve = 1;
    net.configure(limits, Policy::default()).unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let node = bind(&f, vec![]).await;
    let task = f.small(b"test").await;
    let _tracking = node
        .track(&task, [1; 16], Arc::new(|a| a.ip().is_loopback()))
        .await
        .unwrap();
    let other = Config {
        user_hash: [7; 16],
        ..config()
    };
    assert_eq!(
        node.check_udp(tcp(&l), other, None, deadline())
            .await
            .unwrap_err(),
        Ed2kError::Kernel(Error::Conflict)
    );
    assert_eq!(
        node.check_udp(tcp(&l), config(), None, deadline())
            .await
            .unwrap_err(),
        Ed2kError::Network(NetworkError::Capacity)
    );
    let denied = "192.0.2.1:4662".parse().unwrap();
    assert_eq!(
        node.check_udp(denied, config(), None, deadline())
            .await
            .unwrap_err(),
        Ed2kError::Network(NetworkError::Policy)
    );
    assert_eq!(net.usage().recent_dials, 0);
    assert_eq!(net.usage().dialing, 0);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn protected_index_checks_receiver_then_reverses_the_challenge_and_ack() {
    let f = Fixture::new().await;
    let node = bind(&f, vec![]).await;
    let service = node
        .serve_sources(Arc::new(|a| a.ip().is_loopback()))
        .unwrap();
    let s = UdpSocket::bind(listen()).await.unwrap();
    let target = digest(b"wire");
    let offer = files::packets::publication(target, 4662, address(&s).port(), 4);
    send(&s, &node, &seal(&offer, true, 0)).await;
    send(&s, &node, &seal(&[0xe4, 0x60], true, 0)).await;
    let (key, pong) = open(&s, &node, false, KEY).await;
    assert_eq!(pong[1], 0x61);
    assert_eq!(service.sources(), 0);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    send(&s, &node, &seal(&offer, false, key)).await;
    assert_eq!(open(&s, &node, false, KEY).await.1, [0xe4, 1]);
    let mut info = bootstrap(SEED, &[]);
    info[20] = 8;
    send(&s, &node, &seal(&info, false, key)).await;
    let (_, challenge) = open(&s, &node, false, KEY).await;
    assert_eq!(&challenge[..3], &[0xe4, 0x21, 2]);
    send(&s, &node, &found(&challenge, &[])).await;
    send(&s, &node, &seal(&[0xe4, 0x60], false, key)).await;
    assert_eq!(open(&s, &node, false, KEY).await.1[1], 0x61);
    assert_eq!(service.sources(), 0);
    send(&s, &node, &seal(&found(&challenge, &[]), false, key)).await;
    let (_, ack) = open(&s, &node, false, KEY).await;
    assert_eq!(&ack[..2], &[0xe4, 0x4b]);
    assert_eq!(&ack[2..18], &wire_id(target));
    assert_eq!(service.sources(), 1);
    assert!(node.contacts().unwrap().is_empty());
    node.shutdown().await;
    f.close().await;
}
