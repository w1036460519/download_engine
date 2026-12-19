use super::*;

pub(super) fn dial(
    c: &ChannelLease,
    d: Arc<Driver>,
    p: Option<Arc<dyn RendezvousProvider>>,
) -> JoinHandle<Result<ConnectionId, NetworkError>> {
    let c = c.clone();
    tokio::spawn(async move { c.connect(d, p).await })
}

#[tokio::test(start_paused = true)]
async fn one_shared_attempt_survives_removing_the_first_http_subscriber() {
    let (h, w) = start(limits(), policy());
    let a = task(&h, Http, "a").await;
    let b = task(&h, Http, "b").await;
    let one = channel(&h, source(&h, a, spec(Http, 1)).await).await;
    let sb = source(&h, b, spec(Http, 1)).await;
    let two = channel(&h, sb).await;
    let d = Driver::script([Reply::Stall]);
    let f = dial(&one, d.clone(), None);
    d.started.notified().await;
    let g = dial(&two, d.clone(), None);
    tokio::task::yield_now().await;
    let remove = h.submit(Command::Remove(a)).await.unwrap();
    assert_eq!(f.await.unwrap(), Err(NetworkError::Stale));
    drop(one);
    remove.wait().await.unwrap();
    assert!(!d.call(0).cancel.is_cancelled());
    d.release.notify_one();
    let cid = g.await.unwrap().unwrap();
    assert_eq!(two.connection(), Some(cid));
    let third = channel(&h, sb).await;
    assert_eq!(third.connect(d.clone(), None).await, Ok(cid));
    assert_eq!(d.count(), 1);
    drop((two, third));
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn verified_inbound_wins_before_dial_failure_and_closes_duplicate() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Bt, "bt").await;
    let c = channel(&h, source(&h, id, invited(3)).await).await;
    let d = Driver::script([Reply::Stall]);
    let service = Arc::new(Service::default());
    let f = dial(&c, d.clone(), Some(service.clone()));
    d.started.notified().await;
    let net = h.network();
    let incoming = net.inbound(addr(3), None).unwrap();
    let cid = incoming.id();
    let close_notice = incoming.cancellation();
    assert_eq!(incoming.accept(&c, proof(spec(Bt, 3).endpoint)), Ok(cid));
    assert_eq!(f.await.unwrap(), Ok(cid));
    assert!(d.call(0).cancel.is_cancelled());
    assert_eq!(service.calls(), 0);
    let duplicate = net.inbound(addr(3), None).unwrap();
    let cancelled = duplicate.cancellation();
    assert_eq!(duplicate.accept(&c, proof(spec(Bt, 3).endpoint)), Ok(cid));
    assert!(cancelled.is_cancelled());
    assert_eq!((net.usage().connected, net.usage().inbound), (1, 1));
    drop(c);
    assert!(close_notice.is_cancelled());
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn only_pending_ed2k_callback_can_use_the_reserved_inbound_permit() {
    let mut l = limits();
    l.connections = 2;
    l.inbound = 2;
    let (h, w) = start(l, policy());
    let net = h.network();
    let untrusted = net.inbound(addr(5), None).unwrap();
    assert_eq!(net.usage().occupied, 1);
    assert_eq!(
        net.inbound(addr(6), None).err(),
        Some(NetworkError::Capacity)
    );
    let id = task(&h, Ed2k, "callback").await;
    let mut sp = spec(Ed2k, 1);
    sp.routes[0].path = Path::ServerCallback;
    let c = channel(&h, source(&h, id, sp).await).await;
    let d = Driver::script([Reply::Stall]);
    let f = dial(&c, d.clone(), None);
    d.started.notified().await;
    let attempt = d.call(0).attempt;
    let incoming = net.inbound(addr(1), Some(attempt)).unwrap();
    // 同一次回调的等待和入站握手复用一个物理名额。
    assert_eq!(net.usage().occupied, 2);
    assert_eq!(
        net.inbound(addr(1), Some(attempt)).err(),
        Some(NetworkError::Stale)
    );
    let cid = incoming.accept(&c, proof(spec(Ed2k, 1).endpoint)).unwrap();
    assert_eq!(f.await.unwrap(), Ok(cid));
    assert_eq!(net.path(cid), Some(Path::ServerCallback));
    assert_eq!(
        net.inbound(addr(1), Some(attempt)).err(),
        Some(NetworkError::Stale)
    );
    assert_eq!(net.usage().inbound, 2);
    let expired = untrusted.cancellation();
    advance(l.attempt_timeout).await;
    expired.cancelled().await;
    assert_eq!(net.usage().inbound, 1);
    assert_eq!(net.usage().occupied, 1);
    drop((untrusted, c));
    assert_eq!(net.usage().occupied, 0);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn network_change_revocation_and_readd_cannot_reanimate_old_negotiation() {
    for action in 0..4 {
        let (h, w) = start(limits(), policy());
        let net = h.network();
        let original = task(&h, Bt, "bt").await;
        let src = source(&h, original, invited(1)).await;
        let c = channel(&h, src).await;
        let service = Arc::new(Service {
            stalled: true,
            ..Default::default()
        });
        let d = Driver::script([Reply::Fail(Failure::Unreachable)]);
        let f = dial(&c, d.clone(), Some(service.clone()));
        service.started.notified().await;
        let ticket = service.last.lock().unwrap().as_ref().unwrap().clone();
        assert_eq!(net.usage().negotiations, 1);
        let mut removal = None;
        match action {
            0 => {
                assert!(net.network_changed().unwrap() > ticket.epoch);
                // 当前线程尚未让出执行权，协商 future 仍在收尾。
                assert_eq!(net.usage().draining, 1);
            }
            1 => net.revoke_assistance(original).unwrap(),
            2 => {
                removal = Some(h.submit(Command::Remove(original)).await.unwrap());
            }
            _ => {
                h.set_online(false).await.unwrap();
                h.set_online(true).await.unwrap();
            }
        }
        c.cancelled().await;
        assert_eq!(f.await.unwrap(), Err(NetworkError::Stale));
        assert!(ticket.cancel.is_cancelled());
        assert_eq!(net.usage().negotiations, 0);
        assert_eq!(d.count(), 1);
        drop(c);
        if let Some(remove) = removal {
            remove.wait().await.unwrap();
            let new = task(&h, Bt, "bt").await;
            assert_ne!(original, new);
            assert_eq!(
                h.channel(src, Download).await.err(),
                Some(NetworkError::Control(Error::Missing))
            );
            assert!(net.sources(new).is_empty());
        } else if action != 1 {
            assert_eq!(
                h.channel(src, Download).await.err(),
                Some(NetworkError::Stale)
            );
        }
        close(h, w).await;
    }
}

#[tokio::test(start_paused = true)]
async fn quota_failures_do_not_consume_dial_rate_and_lowering_limits_keeps_established_streams() {
    let mut l = limits();
    l.dialing = 1;
    l.dials_per_second = 1;
    let (h, w) = start(l, policy());
    let id = task(&h, Bt, "a").await;
    let one = channel(&h, source(&h, id, spec(Bt, 1)).await).await;
    let two = channel(&h, source(&h, id, spec(Bt, 2)).await).await;
    let d = Driver::script([Reply::Stall, Reply::Stall]);
    let f = dial(&one, d.clone(), None);
    d.started.notified().await;
    assert_eq!(
        two.connect(d.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    d.release.notify_one();
    let a = f.await.unwrap().unwrap();
    assert_eq!(
        two.connect(d.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(h.network().usage().recent_dials, 1);
    advance(Duration::from_secs(1)).await;
    let g = dial(&two, d.clone(), None);
    d.started.notified().await;
    l.dialing = 0;
    h.network().configure(l, policy()).unwrap();
    assert_eq!(g.await.unwrap(), Err(NetworkError::Stale));
    assert_eq!(one.connection(), Some(a));
    assert!(d.call(1).cancel.is_cancelled());
    drop((one, two));
    close(h, w).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_http_demand_has_one_dial_and_no_reference_leak() {
    let (h, w) = start(limits(), policy());
    let d = Driver::script([]);
    let start = Arc::new(tokio::sync::Barrier::new(8));
    let mut jobs = Vec::new();
    for i in 0..8 {
        let id = task(&h, Http, &i.to_string()).await;
        let c = channel(&h, source(&h, id, spec(Http, 1)).await).await;
        let driver = d.clone();
        let ready = start.clone();
        jobs.push(tokio::spawn(async move {
            ready.wait().await;
            let cid = c.connect(driver, None).await.unwrap();
            (c, cid)
        }));
    }
    let mut leases = Vec::new();
    for job in jobs {
        leases.push(job.await.unwrap());
    }
    let cid = leases[0].1;
    assert!(
        leases
            .iter()
            .all(|(c, id)| *id == cid && c.connection() == Some(cid))
    );
    assert_eq!(d.count(), 1);
    let net = h.network();
    assert_eq!((net.usage().connected, net.usage().streams), (1, 8));
    net.disconnect(cid, Duration::from_secs(10)).unwrap();
    assert!(leases.iter().all(|(c, _)| c.is_cancelled()));
    drop(leases);
    assert!(d.call(0).cancel.is_cancelled());
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn disabling_assistance_then_p2p_keeps_unaffected_streams_alive() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let id = task(&h, Bt, "a").await;
    let http = task(&h, Http, "b").await;
    let src = source(&h, id, invited(1)).await;
    let assisted = channel(&h, src).await;
    let native = channel(&h, source(&h, id, spec(Bt, 2)).await).await;
    let web = channel(&h, source(&h, http, spec(Http, 4)).await).await;
    let d = Driver::script([Reply::Fail(Failure::Timeout)]);
    let service = Arc::new(Service::default());
    let cid = assisted
        .connect(d.clone(), Some(service.clone()))
        .await
        .unwrap();
    assert!(
        service
            .last
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .cancel
            .is_cancelled()
    );
    let extra = channel(&h, src).await;
    assert_eq!(extra.connect(d.clone(), None).await, Ok(cid));
    native.connect(d.clone(), None).await.unwrap();
    web.connect(d.clone(), None).await.unwrap();
    let mut p = Policy::default();
    net.configure(limits(), p).unwrap();
    assert!(assisted.is_cancelled() && extra.is_cancelled());
    assert!(!native.is_cancelled() && !web.is_cancelled());
    p.p2p = false;
    net.configure(limits(), p).unwrap();
    assert!(native.is_cancelled() && !web.is_cancelled());
    assert_eq!(
        h.register_source(id, spec(Bt, 3)).await,
        Err(NetworkError::Policy)
    );
    drop((assisted, extra, native, web));
    close(h, w).await;
}
