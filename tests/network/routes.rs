use super::*;

#[tokio::test(start_paused = true)]
async fn authorized_assistance_after_all_native_routes_and_revoke_only_the_assisted_path() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Bt, "bt").await;
    let mut invited = invited(1);
    invited.routes.push(Route {
        path: Path::Utp,
        address: addr(1),
    });
    let src = source(&h, id, invited).await;
    let direct = channel(&h, source(&h, id, spec(Bt, 2)).await).await;
    let assisted = channel(&h, src).await;
    let driver = Driver::script([
        Reply::Fail(Failure::Unreachable),
        Reply::Fail(Failure::Timeout),
    ]);
    let service = Arc::new(Service::default());
    let cid = assisted
        .connect(driver.clone(), Some(service.clone()))
        .await
        .unwrap();
    assert_eq!(driver.call(0).route.path, Path::Tcp);
    assert_eq!(driver.call(1).route.path, Path::Utp);
    assert_eq!(driver.call(2).route.address, addr(201));
    assert_eq!(h.network().path(cid), Some(Path::Assisted));
    assert_eq!(service.calls(), 1);
    assert_eq!(
        h.network().stats(src).unwrap().last_failure,
        Some((Path::Utp, Failure::Timeout))
    );
    drop(service);
    let other = direct.connect(driver.clone(), None).await.unwrap();
    assert_eq!(assisted.connection(), Some(cid));
    h.network().revoke_assistance(id).unwrap();
    assert!(assisted.is_cancelled());
    assert!(driver.call(2).cancel.is_cancelled());
    assert_eq!(direct.connection(), Some(other));
    drop((direct, assisted));
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn refusal_content_queue_and_local_limits_never_invoke_provider() {
    let (h, w) = start(limits(), policy());
    let service = Arc::new(Service::default());
    for (i, reason) in [
        Failure::Refused,
        Failure::Credentials,
        Failure::Content,
        Failure::Queued,
        Failure::Throttled,
        Failure::Revoked,
    ]
    .into_iter()
    .enumerate()
    {
        let id = task(&h, Bt, &i.to_string()).await;
        let c = channel(&h, source(&h, id, invited(i as u8 + 1)).await).await;
        let d = Driver::script([Reply::Fail(reason)]);
        assert_eq!(
            c.connect(d.clone(), Some(service.clone())).await,
            Err(NetworkError::Failed(reason))
        );
        assert_eq!(d.count(), 1);
    }
    assert_eq!(service.calls(), 0);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn private_missing_expired_disabled_proxy_and_http_skip_service() {
    let service = Arc::new(Service::default());
    for i in 0..6 {
        let mut p = policy();
        let mut sp = invited(1);
        match i {
            0 => sp.private = true,
            1 => sp.invitation = None,
            2 => sp.invitation.as_mut().unwrap().expires = Instant::now(),
            3 => p.assistance = false,
            4 => {
                p.proxy = Some(Proxy {
                    address: addr(4),
                    profile: 7,
                })
            }
            _ => sp.endpoint = spec(Http, 1).endpoint,
        }
        let (h, w) = start(limits(), p);
        let id = task(&h, if i == 5 { Http } else { Bt }, "one").await;
        let src = source(&h, id, sp).await;
        let c = channel(&h, src).await;
        let d = Driver::script([Reply::Fail(Failure::Unreachable)]);
        assert_eq!(
            c.connect(d.clone(), Some(service.clone())).await,
            Err(NetworkError::Failed(Failure::Unreachable))
        );
        assert_eq!(d.count(), 1);
        assert!(d.call(0).proxy == p.proxy);
        assert_eq!(service.calls(), 0);
        drop(c);
        close(h, w).await;
    }
}

#[tokio::test(start_paused = true)]
async fn strict_proxy_never_dials_udp_or_accepts_direct_inbound() {
    let mut p = policy();
    p.proxy = Some(Proxy {
        address: addr(2),
        profile: 1,
    });
    let (h, w) = start(limits(), p);
    let id = task(&h, Bt, "proxy").await;
    let mut sp = invited(1);
    sp.routes[0].path = Path::Utp;
    let c = channel(&h, source(&h, id, sp).await).await;
    let d = Driver::script([]);
    assert_eq!(
        c.connect(d.clone(), Some(Arc::new(Service::default())))
            .await,
        Err(NetworkError::Policy)
    );
    assert_eq!(
        h.network().inbound(addr(1), None).err(),
        Some(NetworkError::Policy)
    );
    assert_eq!(d.count(), 0);
    assert_eq!(h.network().usage().recent_dials, 0);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn offline_service_and_wrong_node_never_create_a_connection_or_loop() {
    for offline in [false, true] {
        let (h, w) = start(limits(), policy());
        let id = task(&h, Bt, "bt").await;
        let src = source(&h, id, invited(3)).await;
        let c = channel(&h, src).await;
        let d = Driver::script([Reply::Fail(Failure::Unreachable), Reply::WrongNode]);
        let service = Arc::new(Service {
            failure: offline.then_some(Failure::ServiceOffline),
            ..Default::default()
        });
        let reason = if offline {
            Failure::ServiceOffline
        } else {
            Failure::Credentials
        };
        assert_eq!(
            c.connect(d.clone(), Some(service.clone())).await,
            Err(NetworkError::Failed(reason))
        );
        assert_eq!(c.connection(), None);
        assert_eq!(service.calls(), 1);
        assert_eq!(d.count(), if offline { 1 } else { 2 });
        assert!(matches!(
            c.connect(d.clone(), Some(service.clone())).await,
            Err(NetworkError::RetryAt(_))
        ));
        advance(Duration::from_secs(3)).await;
        let _ = c.connect(d.clone(), Some(service.clone())).await;
        assert_eq!(service.calls(), 1);
        drop(c);
        close(h, w).await;
    }
}

#[tokio::test(start_paused = true)]
async fn timeout_backs_off_only_the_failed_address_without_spending_an_extra_token() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Ed2k, "ed").await;
    let src = source(&h, id, spec(Ed2k, 1)).await;
    let a = channel(&h, src).await;
    let d = Driver::script([Reply::Stall]);
    let start = Instant::now();
    assert_eq!(
        a.connect(d.clone(), None).await,
        Err(NetworkError::Failed(Failure::Timeout))
    );
    assert_eq!(start.elapsed(), limits().attempt_timeout);
    assert!(d.call(0).cancel.is_cancelled());
    drop(a);
    let b = channel(&h, src).await;
    let until = Instant::now() + limits().retry;
    assert_eq!(
        b.connect(d.clone(), None).await,
        Err(NetworkError::RetryAt(until))
    );
    assert_eq!(d.count(), 1);
    let mut replacement = spec(Ed2k, 1);
    replacement.routes[0].address = addr(2);
    assert_eq!(source(&h, id, replacement).await, src);
    b.connect(d.clone(), None).await.unwrap();
    assert_eq!(d.call(1).route.address, addr(2));
    drop(b);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn invitation_without_native_candidates_still_needs_an_authorized_provider() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Bt, "ticket").await;
    let mut sp = invited(1);
    sp.routes.clear();
    let c = channel(&h, source(&h, id, sp).await).await;
    let d = Driver::script([]);
    assert_eq!(c.connect(d.clone(), None).await, Err(NetworkError::Policy));
    assert_eq!(h.network().usage().recent_dials, 0);
    let service = Arc::new(Service::default());
    let cid = c.connect(d.clone(), Some(service)).await.unwrap();
    assert_eq!(h.network().path(cid), Some(Path::Assisted));
    assert_eq!(d.count(), 1);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn service_cannot_redirect_probes_to_local_addresses() {
    let (h, w) = start(limits(), policy());
    for (i, address) in [
        "127.0.0.1:80",
        "10.1.2.3:80",
        "[::ffff:127.0.0.1]:80",
        "[fe80::1]:80",
        "[::1]:80",
    ]
    .iter()
    .enumerate()
    {
        let id = task(&h, Bt, &i.to_string()).await;
        let c = channel(&h, source(&h, id, invited(i as u8 + 1)).await).await;
        let d = Driver::script([Reply::Fail(Failure::Unreachable)]);
        let service = Arc::new(Service {
            address: Some(address.parse().unwrap()),
            ..Default::default()
        });
        assert_eq!(
            c.connect(d.clone(), Some(service)).await,
            Err(NetworkError::Failed(Failure::Credentials))
        );
        assert_eq!(d.count(), 1);
    }
    close(h, w).await;
}
