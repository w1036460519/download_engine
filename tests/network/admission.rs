//! 使用同一套公开接口检查失败的原子性。拒绝一次握手后旧通道仍可重新申请。
use super::*;

const INVALID: NetworkError = NetworkError::Control(Error::InvalidInput);
const BAD_PROOF: NetworkError = NetworkError::Failed(Failure::Credentials);

#[tokio::test(start_paused = true)]
async fn rejected_limit_updates_do_not_cancel_live_connections_or_rotate_epoch() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let epoch = net.epoch();
    let id = task(&h, Bt, "file").await;
    let c = channel(&h, source(&h, id, spec(Bt, 1)).await).await;
    let conn = c.connect(Driver::script([]), None).await.unwrap();
    for l in [
        Limits {
            callback_reserve: limits().inbound + 1,
            ..limits()
        },
        Limits {
            connections: 0,
            ..limits()
        },
        Limits {
            attempt_timeout: Duration::ZERO,
            ..limits()
        },
        Limits {
            timeout: Duration::MAX,
            ..limits()
        },
        Limits {
            retry: Duration::ZERO,
            ..limits()
        },
    ] {
        assert_eq!(
            net.configure(
                l,
                Policy {
                    p2p: false,
                    ..policy()
                }
            ),
            Err(INVALID)
        );
        assert_eq!(net.epoch(), epoch);
        assert_eq!(c.connection(), Some(conn));
    }
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn closed_kernel_never_reopens_admission() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let permit = net.inbound(addr(1), None).unwrap();
    let token = permit.cancellation();
    h.shutdown().await.unwrap();
    w.await.unwrap();
    assert!(token.is_cancelled());
    assert_eq!(net.usage().occupied, 0);
    let closed = NetworkError::Control(Error::Closed);
    assert_eq!(net.network_changed(), Err(closed));
    assert_eq!(net.configure(limits(), policy()), Err(closed));
    assert_eq!(net.inbound(addr(1), None).err(), Some(closed));
}

#[tokio::test(start_paused = true)]
async fn disabling_p2p_invalidates_inflight_inbound_even_after_reenabling() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let id = task(&h, Bt, "file").await;
    let s = source(&h, id, spec(Bt, 1)).await;
    let c = channel(&h, s).await;
    let permit = net.inbound(addr(1), None).unwrap();
    net.configure(
        limits(),
        Policy {
            p2p: false,
            ..policy()
        },
    )
    .unwrap();
    assert!(permit.cancellation().is_cancelled() && c.is_cancelled());
    assert_eq!(net.usage().occupied, 0);
    assert_eq!(net.usage().sources, 0);
    assert_eq!(
        h.register_source(id, spec(Bt, 1)).await,
        Err(NetworkError::Policy)
    );
    net.configure(limits(), policy()).unwrap();
    assert_eq!(
        permit.accept(&c, proof(spec(Bt, 1).endpoint)),
        Err(NetworkError::Stale)
    );
    assert_eq!(
        h.channel(s, Download).await.err(),
        Some(NetworkError::Stale)
    );
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn route_types_and_expiration_are_checked_before_consuming_a_source_slot() {
    let (h, w) = start(
        Limits {
            sources: 1,
            ..limits()
        },
        policy(),
    );
    for (p, path) in [
        (Bt, Path::Assisted),
        (Bt, Path::ServerCallback),
        (Bt, Path::Buddy),
        (Http, Path::UdpCallback),
        (Bt, Path::UdpCallback),
    ] {
        let id = task(&h, p, &format!("{path:?}")).await;
        let mut proposed = spec(p, 1);
        proposed.routes[0].path = path;
        assert_eq!(h.register_source(id, proposed).await, Err(INVALID));
        let mut expired = spec(p, 1);
        expired.expires = Instant::now();
        assert_eq!(h.register_source(id, expired).await, Err(INVALID));
        let mut empty = spec(p, 1);
        empty.routes.clear();
        assert_eq!(h.register_source(id, empty).await, Err(INVALID));
        let valid = source(&h, id, spec(p, 1)).await;
        assert_eq!(h.network().sources(id), vec![valid]);
    }
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn http_authority_rejects_credentials_paths_and_whitespace_and_has_no_peer() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Http, "file").await;
    for authority in [
        "",
        "a@host",
        "host/path",
        "host?key",
        "host#frag",
        "host\t:80",
    ] {
        let mut proposed = spec(Http, 1);
        if let Endpoint::Http { authority: a, .. } = &mut proposed.endpoint {
            *a = authority.into();
        }
        assert_eq!(h.register_source(id, proposed).await, Err(INVALID));
    }
    let valid = source(&h, id, spec(Http, 1)).await;
    assert!(valid.peer().is_none());
    let c = channel(&h, valid).await;
    assert_eq!(
        h.network()
            .inbound(addr(1), None)
            .unwrap()
            .accept(&c, proof(spec(Http, 1).endpoint)),
        Err(BAD_PROOF)
    );
    assert_eq!(h.network().usage().occupied, 0);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn failed_route_merge_and_ticket_replacement_do_not_mutate_old_grant() {
    let (h, w) = start(
        Limits {
            routes: 1,
            ..limits()
        },
        policy(),
    );
    let id = task(&h, Bt, "file").await;
    let s = source(&h, id, invited(1)).await;
    let mut replacement = invited(1);
    replacement.routes[0].address = addr(2);
    assert_eq!(
        h.register_source(id, replacement).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(
        h.register_source(id, spec(Bt, 1)).await,
        Err(NetworkError::Control(Error::Conflict))
    );
    let c = channel(&h, s).await;
    let d = Driver::script([]);
    c.connect(d.clone(), None).await.unwrap();
    assert_eq!(d.call(0).route.address, addr(1));
    assert_eq!(h.network().sources(id), vec![s]);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn unverified_inbound_must_match_route_and_cannot_introduce_an_assisted_node() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let id = task(&h, Bt, "file").await;
    let mut sp = spec(Bt, 1);
    sp.endpoint = Endpoint::Bt {
        swarm: [1; 32],
        verified: None,
    };
    let c = channel(&h, source(&h, id, sp.clone()).await).await;
    let mut node = proof(sp.endpoint.clone());
    node.node = Some([1; 32]);
    for (a, handshake) in [
        (addr(2), proof(sp.endpoint.clone())),
        (addr(1), node),
        (addr(1), proof(spec(Bt, 3).endpoint)),
    ] {
        let permit = net.inbound(a, None).unwrap();
        let token = permit.cancellation();
        assert_eq!(permit.accept(&c, handshake), Err(BAD_PROOF));
        assert!(token.is_cancelled());
        assert!(c.connection().is_none());
        assert_eq!(net.usage().occupied, 0);
    }
    net.inbound(addr(1), None)
        .unwrap()
        .accept(&c, proof(sp.endpoint))
        .unwrap();
    assert_eq!(net.connections(id).len(), 1);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn verified_peer_may_use_a_new_endpoint_but_stale_disconnect_cannot_close_successor() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let id = task(&h, Bt, "file").await;
    let s = source(&h, id, spec(Bt, 1)).await;
    let first = channel(&h, s).await;
    let old = net
        .inbound(addr(2), None)
        .unwrap()
        .accept(&first, proof(spec(Bt, 1).endpoint))
        .unwrap();
    assert_eq!(net.disconnect(old, Duration::MAX), Err(INVALID));
    assert_eq!(first.connection(), Some(old));
    net.disconnect(old, Duration::ZERO).unwrap();
    let next = channel(&h, s).await;
    let fresh = next.connect(Driver::script([]), None).await.unwrap();
    assert_eq!(
        net.disconnect(old, Duration::from_secs(2)),
        Err(NetworkError::Stale)
    );
    assert_eq!(next.connection(), Some(fresh));
    drop((first, next));
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn foreign_kernel_cannot_attach_a_socket_or_a_transfer_lease() {
    let (h, w) = start(limits(), policy());
    let (other, worker) = start(limits(), policy());
    let a = task(&h, Bt, "file").await;
    let b = task(&other, Bt, "file").await;
    let c = channel(&h, source(&h, a, spec(Bt, 1)).await).await;
    let incoming = other.network().inbound(addr(1), None).unwrap();
    assert_eq!(
        incoming.accept(&c, proof(spec(Bt, 1).endpoint)),
        Err(NetworkError::Stale)
    );
    assert_eq!(other.network().usage().occupied, 0);
    assert_eq!(
        c.bind(h.download_ready(a).await.unwrap()).err(),
        Some(NetworkError::Stale)
    );
    c.connect(Driver::script([]), None).await.unwrap();
    assert_eq!(
        c.bind(other.download_ready(b).await.unwrap()).err(),
        Some(NetworkError::Stale)
    );
    drop(c.bind(h.download_ready(a).await.unwrap()).unwrap());
    drop(c);
    close(other, worker).await;
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn cancelled_callback_returns_the_inbound_permit_and_ignores_late_proof() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Ed2k, "file").await;
    let net = h.network();
    let mut sp = spec(Ed2k, 1);
    sp.routes[0].path = Path::ServerCallback;
    let s = source(&h, id, sp).await;
    let c = channel(&h, s).await;
    let d = Driver::script([Reply::Stall]);
    let f = races::dial(&c, d.clone(), None);
    d.started.notified().await;
    let pending = net.inbound(addr(1), Some(d.call(0).attempt)).unwrap();
    assert_eq!(net.suspend(s.peer().unwrap(), Instant::now()), Err(INVALID));
    net.suspend(s.peer().unwrap(), until()).unwrap();
    assert!(pending.cancellation().is_cancelled());
    assert_eq!(
        pending.accept(&c, proof(spec(Ed2k, 1).endpoint)),
        Err(NetworkError::Stale)
    );
    assert!(f.await.unwrap().is_err());
    assert_eq!(net.usage().occupied, 0);
    drop(c);
    close(h, w).await;
}
