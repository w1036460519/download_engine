//! 多个邻居同时引荐同一目标，仍只选一个具备有效授权和发送空间的协调端。
use super::*;
use crate::bt::pex::{book::Contact, wire::Delta};

#[test]
fn relay_prefers_the_observed_udp_mapping_even_if_the_tcp_ports_coincide() {
    let mut book = Book::default();
    let port = 6400;
    let addr = SocketAddr::from(([192, 0, 2, 1], port));
    let contact = Contact {
        swarm: Swarm::V1,
        remote: addr,
        local: ([192, 0, 2, 2], 7000).into(),
        identity: [1; 20],
        incoming: false,
        port: None,
        extension: Some(2),
        reset: false,
        utp: false,
        encrypted: false,
    };
    let tcp = ConnectionId::for_test();
    let udp = ConnectionId::for_test();
    let tcp_in = ConnectionId::for_test();
    book.live.insert(
        tcp_in,
        Contact {
            incoming: true,
            remote: (addr.ip(), 6500).into(),
            identity: [2; 20],
            port: Some(port),
            ..contact
        },
    );
    book.live.insert(tcp, contact);
    let utp = Contact {
        utp: true,
        incoming: true,
        identity: [3; 20],
        port: Some(6600),
        ..contact
    };
    book.live.insert(udp, utp);
    let lookup = |book: &Book| book.relay_contact(Swarm::V1, addr).map(|(id, _)| id);
    assert_eq!(lookup(&book), Some(udp));
    assert!(
        book.relay_contact(Swarm::V1, (addr.ip(), 6600).into())
            .is_none()
    );
    assert!(book.relay_contact(Swarm::V2, addr).is_none());
    let conflict = ConnectionId::for_test();
    book.live.insert(
        conflict,
        Contact {
            identity: [4; 20],
            ..utp
        },
    );
    assert_eq!(lookup(&book), None);
    book.live.remove(&conflict);
    book.live.remove(&udp);
    assert_eq!(lookup(&book), Some(tcp));
    book.live.remove(&tcp);
    assert_eq!(lookup(&book), Some(tcp_in));
}

#[test]
fn prefer_observed_mapping_then_known_port_and_skip_unavailable_reporters() {
    let mut book = Book::default();
    let target = SocketAddr::from(([127, 0, 0, 1], 6881));
    let mut introduce = |port, utp, incoming| {
        let id = ConnectionId::for_test();
        let (tx, rx) = mpsc::channel(1);
        book.punch.lanes.insert(
            id,
            Lane {
                code: Some(3),
                tx,
                valid: CancellationToken::new(),
                relay: OnceCell::new(),
                gate: Gate::default(),
                next_relay: None,
                next_offer: None,
            },
        );
        book.live.insert(
            id,
            Contact {
                swarm: Swarm::V1,
                remote: ([127, 0, 0, 1], port).into(),
                local: ([127, 0, 0, 1], 7000).into(),
                identity: [port as u8; 20],
                incoming,
                port: None,
                extension: Some(2),
                reset: false,
                utp,
                encrypted: false,
            },
        );
        book.apply(
            id,
            Delta {
                added: [target].into(),
                ..Default::default()
            },
            10,
        );
        (id, rx)
    };
    let (unknown, _tcp_rx) = introduce(6882, false, false);
    let (known, _inbound_rx) = introduce(6883, false, true);
    let (observed, utp_rx) = introduce(6884, true, false);
    assert_eq!(book.reporter(Swarm::V1, target, false), Some(observed));
    assert_eq!(book.reporter(Swarm::V1, target, true), Some(observed));
    assert_eq!(book.reporter(Swarm::V2, target, true), None);

    let slot = book.punch.lanes[&observed].tx.try_reserve().unwrap();
    assert_eq!(book.reporter(Swarm::V1, target, false), Some(known));
    drop(slot);
    assert_eq!(book.reporter(Swarm::V1, target, false), Some(observed));
    drop(utp_rx);
    assert_eq!(book.reporter(Swarm::V1, target, false), Some(known));
    book.punch.negotiate(known, None);
    assert_eq!(book.reporter(Swarm::V1, target, false), Some(unknown));
    book.withdraw(unknown);
    assert_eq!(book.reporter(Swarm::V1, target, false), None);
}

#[test]
fn early_reply_cannot_confirm_or_consume_a_queued_request() {
    let mut state = State::default();
    let key = (
        ConnectionId::for_test(),
        SocketAddr::from(([192, 0, 2, 5], 6881)),
    );
    let (reply, mut rx) = oneshot::channel();
    let sent = Arc::new(AtomicBool::new(false));
    state.waiting.insert(
        key,
        Waiting {
            reply,
            sent: sent.clone(),
            queued: CancellationToken::new(),
        },
    );
    assert!(state.reply(key, Ok(())));
    assert!(matches!(
        rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    sent.store(true, Ordering::Release);
    assert!(!state.reply((ConnectionId::for_test(), key.1), Ok(())));
    assert!(state.reply(key, Err(2)));
    assert_eq!(rx.try_recv().unwrap(), Err(2));
    assert!(state.waiting.is_empty());
}
