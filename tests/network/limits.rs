use super::*;

#[tokio::test(start_paused = true)]
async fn old_discovery_and_authorization_cannot_cross_epochs_or_change_privacy() {
    let (h, w) = start(limits(), policy());
    let net = h.network();
    let a = task(&h, Bt, "a").await;
    let spec_old = invited(3);
    let src = source(&h, a, spec_old.clone()).await;
    let mut private = spec(Bt, 4);
    private.private = true;
    assert_eq!(
        h.register_source(a, private).await,
        Err(NetworkError::Control(Error::Conflict))
    );
    let e = net.network_changed().unwrap();
    assert_eq!(
        h.register_source(a, spec_old.clone()).await,
        Err(NetworkError::Stale)
    );
    assert_eq!(
        h.channel(src, Download).await.err(),
        Some(NetworkError::Stale)
    );
    let new = source(
        &h,
        a,
        SourceSpec {
            epoch: e,
            ..spec_old
        },
    )
    .await;
    let c = channel(&h, new).await;
    let service = Arc::new(Service::default());
    let d = Driver::script([Reply::Fail(Failure::Timeout)]);
    assert_eq!(
        c.connect(d, Some(service.clone())).await,
        Err(NetworkError::Failed(Failure::Timeout))
    );
    assert_eq!(service.calls(), 0);
    drop(c);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn one_invitation_cannot_be_replayed_by_a_second_task() {
    let (h, w) = start(limits(), policy());
    let a = task(&h, Bt, "a").await;
    let b = task(&h, Bt, "b").await;
    let service = Arc::new(Service {
        failure: Some(Failure::ServiceOffline),
        ..Default::default()
    });
    for id in [a, b] {
        let c = channel(&h, source(&h, id, invited(1)).await).await;
        let d = Driver::script([Reply::Fail(Failure::Timeout)]);
        assert!(c.connect(d, Some(service.clone())).await.is_err());
    }
    assert_eq!(service.calls(), 1);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn per_task_per_ip_and_stream_quotas_precede_driver_invocation() {
    let mut l = limits();
    l.per_task = 1;
    l.per_ip = 1;
    l.task_streams = 2;
    let (h, w) = start(l, policy());
    let a = task(&h, Bt, "a").await;
    let b = task(&h, Bt, "b").await;
    let src = source(&h, a, spec(Bt, 1)).await;
    let one = channel(&h, src).await;
    let d = Driver::script([]);
    one.connect(d.clone(), None).await.unwrap();
    let two = channel(&h, source(&h, a, spec(Bt, 2)).await).await;
    assert_eq!(
        h.channel(src, Download).await.err(),
        Some(NetworkError::Capacity)
    );
    assert_eq!(
        two.connect(d.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    let mut sp = spec(Bt, 3);
    sp.routes[0].address = addr(1);
    let three = channel(&h, source(&h, b, sp).await).await;
    assert_eq!(
        three.connect(d.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(d.count(), 1);
    drop(one);
    two.connect(d.clone(), None).await.unwrap();
    three.connect(d.clone(), None).await.unwrap();
    assert_eq!(d.count(), 3);
    drop((two, three));
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn source_lifetime_and_ed2k_single_active_file_per_peer() {
    let mut l = limits();
    l.sources = 1;
    let (h, w) = start(l, policy());
    let a = task(&h, Ed2k, "a").await;
    let b = task(&h, Ed2k, "b").await;
    let mut sp = spec(Ed2k, 1);
    sp.expires = Instant::now() + Duration::from_secs(1);
    let src = source(&h, a, sp).await;
    let sb = source(&h, b, spec(Ed2k, 1)).await;
    let c = channel(&h, src).await;
    assert_eq!(
        h.register_source(a, spec(Ed2k, 2)).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(
        h.channel(sb, Download).await.err(),
        Some(NetworkError::Capacity)
    );
    drop(c);
    drop(channel(&h, sb).await);
    advance(Duration::from_secs(1)).await;
    assert!(h.network().sources(a).is_empty());
    assert_eq!(
        h.channel(src, Download).await.err(),
        Some(NetworkError::Stale)
    );
    source(&h, a, spec(Ed2k, 2)).await;
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn scope_pause_and_shutdown_wait_for_last_channel_and_reject_new_work() {
    let (h, w) = start(limits(), policy());
    let bt = task(&h, Bt, "bt").await;
    let http = task(&h, Http, "http").await;
    let src = source(&h, bt, spec(Bt, 1)).await;
    let a = channel(&h, src).await;
    let b = channel(&h, source(&h, http, spec(Http, 1)).await).await;
    let d = Driver::script([]);
    a.connect(d.clone(), None).await.unwrap();
    b.connect(d.clone(), None).await.unwrap();
    let r = h
        .submit(Command::Pause(Target::Protocol(Bt)))
        .await
        .unwrap();
    a.cancelled().await;
    assert!(!b.is_cancelled());
    assert_eq!(
        h.channel(src, Download).await.err(),
        Some(NetworkError::Control(Error::Paused))
    );
    drop(a);
    r.wait().await.unwrap();
    apply(&h, Command::Resume(Target::Protocol(Bt))).await;
    drop(channel(&h, src).await);
    let net = h.network();
    h.close().await.unwrap();
    b.cancelled().await;
    assert!(!w.is_finished());
    drop(b);
    w.await.unwrap();
    assert_eq!(net.usage().connected, 0);
    assert_eq!(
        net.inbound(addr(3), None).err(),
        Some(NetworkError::Control(Error::Closed))
    );
}
