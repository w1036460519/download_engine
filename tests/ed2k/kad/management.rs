//! 检查共享额度、暂停回执、换代和最后一个句柄释放。
use super::*;
use download_kernel::ControlBudget;

async fn until(check: impl Fn() -> bool) {
    timeout(common::TIME, async {
        while !check() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn start(node: &Node) -> JoinHandle<Result<download_kernel::ed2k::kad::Report, Ed2kError>> {
    let node = node.clone();
    tokio::spawn(async move { node.bootstrap(deadline()).await })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_drains_in_flight_queries_and_resume_reuses_the_socket() {
    let f = Fixture::new().await;
    let seed = UdpSocket::bind(listen()).await.unwrap();
    let task = f.small(b"test").await;
    let node = bind(&f, vec![address(&seed)]).await;
    let job = start(&node);
    assert_eq!(recv(&seed, &node).await, [0xe4, 1]);
    let net = f.h.network();
    assert_eq!(
        node.bootstrap(deadline()).await.unwrap_err(),
        Ed2kError::Kernel(Error::Busy)
    );
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    command(&f, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    assert_eq!(net.usage().kad_queries, 1);
    let protocol = Target::Protocol(Protocol::Ed2k);
    command(&f, Command::Pause(protocol)).await;
    assert_eq!(net.usage().kad_queries, 0);
    assert!(net.usage().kad_bound);
    assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::Cancelled);
    command(&f, Command::Pause(Target::All)).await;
    command(&f, Command::Resume(protocol)).await;
    assert_eq!(
        node.bootstrap(deadline()).await.unwrap_err(),
        Ed2kError::Network(NetworkError::Policy)
    );
    send(&seed, &node, &bootstrap(SEED, &[])).await;
    send(&seed, &node, &[0xe4, 0x60]).await;
    assert!(
        timeout(Duration::from_millis(40), seed.recv_from(&mut [0; 64]))
            .await
            .is_err()
    );
    command(&f, Command::Resume(Target::All)).await;
    assert!(node.contacts().unwrap().is_empty());
    let job = start(&node);
    assert_eq!(recv(&seed, &node).await, [0xe4, 1]);
    node.shutdown().await;
    assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::Cancelled);
    assert!(!net.usage().kad_bound);
    let _free = UdpSocket::bind(node.local_addr()).await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn token_waiters_hold_no_dial_and_are_gone_before_pause_returns() {
    let f = Fixture::new().await;
    let seed = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&seed)]).await;
    let bw = f.h.bandwidth();
    let budget = ControlBudget {
        bytes_per_second: 1.try_into().unwrap(),
        burst_bytes: 128.try_into().unwrap(),
        max_message: 128.try_into().unwrap(),
        messages_per_second: 1.try_into().unwrap(),
        burst_messages: 1.try_into().unwrap(),
        max_waiters: 4.try_into().unwrap(),
    };
    tokio::time::sleep(Duration::from_millis(2)).await;
    for dir in [Upload, Down] {
        bw.set_control(dir, budget).unwrap();
        bw.control_message(
            dir,
            128,
            &tokio_util::sync::CancellationToken::new(),
            || Ok(()),
        )
        .await
        .unwrap();
    }
    let job = start(&node);
    send(&seed, &node, &[0xe4, 0x60]).await;
    until(|| bw.control_usage(Upload).waiting == 1 && bw.control_usage(Down).waiting == 1).await;
    assert_eq!(f.h.network().usage().kad_queries, 0);
    command(&f, Command::Pause(Target::All)).await;
    for dir in [Upload, Down] {
        assert_eq!(bw.control_usage(dir).waiting, 0);
        assert_eq!(bw.control_usage(dir).bytes.transferred, 128);
    }
    assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::Cancelled);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert!(seed.try_recv_from(&mut [0; 64]).is_err());
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn callback_reserve_single_port_and_ip_budget_are_shared_with_peer_connections() {
    let f = Fixture::new().await;
    let net = f.h.network();
    let mut limits = common::limits();
    limits.connections = 1;
    limits.inbound = 1;
    limits.callback_reserve = 1;
    limits.per_ip = 1;
    net.configure(limits, Policy::default()).unwrap();
    let seed = UdpSocket::bind(listen()).await.unwrap();
    let settings = config_for(LOCAL, vec![address(&seed)]);
    assert!(matches!(
        Node::bind(&f.h, listen(), settings.clone()).await,
        Err(Ed2kError::Network(NetworkError::Capacity))
    ));
    limits.connections = 3;
    limits.inbound = 3;
    net.configure(limits, Policy::default()).unwrap();
    let node = Node::bind(&f.h, listen(), settings.clone()).await.unwrap();
    assert!(matches!(
        Node::bind(&f.h, listen(), settings).await,
        Err(Ed2kError::Network(NetworkError::Capacity))
    ));
    let peer = net.inbound(address(&seed).into(), None).unwrap();
    assert_eq!(
        node.bootstrap(Instant::now() + Duration::from_millis(85))
            .await
            .unwrap_err(),
        Ed2kError::Timeout
    );
    assert_eq!(net.usage().recent_dials, 0);
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    drop(peer);
    let job = start(&node);
    assert_eq!(recv(&seed, &node).await, [0xe4, 1]);
    assert!(matches!(
        net.inbound("[::ffff:127.0.0.1]:3210".parse().unwrap(), None),
        Err(NetworkError::Capacity)
    ));
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    until(|| net.usage().kad_queries == 0).await;
    drop(net.inbound(address(&seed).into(), None).unwrap());
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn offline_change_proxy_and_p2p_disable_permanently_revoke_the_old_handle() {
    let f = Fixture::new().await;
    let net = f.h.network();
    let seed = UdpSocket::bind(listen()).await.unwrap();
    for step in 0..4 {
        let node = bind(&f, vec![address(&seed)]).await;
        let job = start(&node);
        assert_eq!(recv(&seed, &node).await, [0xe4, 1]);
        match step {
            0 => {
                net.network_changed().unwrap();
            }
            1 => f.h.set_online(false).await.unwrap(),
            2 => {
                net.configure(
                    common::limits(),
                    Policy {
                        p2p: false,
                        ..Policy::default()
                    },
                )
                .unwrap();
            }
            _ => {
                net.configure(
                    common::limits(),
                    Policy {
                        proxy: Some(Proxy {
                            address: address(&seed).into(),
                            profile: 1,
                        }),
                        ..Policy::default()
                    },
                )
                .unwrap();
            }
        }
        assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::Cancelled);
        until(|| !net.usage().kad_bound).await;
        if step != 0 {
            assert!(matches!(
                Node::bind(&f.h, listen(), config_for(LOCAL, vec![])).await,
                Err(Ed2kError::Network(NetworkError::Policy))
            ));
        }
        f.h.set_online(true).await.unwrap();
        net.configure(common::limits(), Policy::default()).unwrap();
        assert_eq!(node.contacts().unwrap_err(), Ed2kError::Cancelled);
        node.shutdown().await;
    }
    f.close().await;
}

#[tokio::test]
async fn restored_pause_failed_bind_last_drop_and_engine_shutdown_release_the_port() {
    let f = Fixture::new().await;
    command(&f, Command::Pause(Target::Protocol(Protocol::Ed2k))).await;
    let f = Fixture::open(f.close().await).await;
    let net = f.h.network();
    let settings = config_for(LOCAL, vec![]);
    assert!(matches!(
        Node::bind(&f.h, listen(), settings.clone()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    command(&f, Command::Resume(Target::Protocol(Protocol::Ed2k))).await;
    let socket = UdpSocket::bind(listen()).await.unwrap();
    let addr = address(&socket);
    assert!(matches!(
        Node::bind(&f.h, addr, settings.clone()).await,
        Err(Ed2kError::Io(io::ErrorKind::AddrInUse))
    ));
    assert!(!net.usage().kad_bound);
    drop(socket);
    for _ in 0..5 {
        let node = Node::bind(&f.h, addr, settings.clone()).await.unwrap();
        let copy = node.clone();
        drop(node);
        assert!(net.usage().kad_bound);
        drop(copy);
        until(|| !net.usage().kad_bound).await;
    }
    let node = Node::bind(&f.h, addr, settings).await.unwrap();
    f.close().await;
    assert!(!net.usage().kad_bound);
    assert_eq!(node.contacts().unwrap_err(), Ed2kError::Cancelled);
    let _free = UdpSocket::bind(addr).await.unwrap();
}

#[tokio::test]
async fn stalled_local_ingress_is_not_a_remote_failure() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let seed = Node::bind(&a.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let node = bind(&b, vec![seed.local_addr()]).await;
    node.bootstrap(deadline()).await.unwrap();
    let bw = b.h.bandwidth();
    tokio::time::sleep(Duration::from_millis(2)).await;
    bw.set_control(
        Down,
        ControlBudget {
            bytes_per_second: 1.try_into().unwrap(),
            burst_bytes: 1024.try_into().unwrap(),
            max_message: 1024.try_into().unwrap(),
            messages_per_second: 1.try_into().unwrap(),
            burst_messages: 1.try_into().unwrap(),
            max_waiters: 4.try_into().unwrap(),
        },
    )
    .unwrap();
    bw.control_message(
        Down,
        1024,
        &tokio_util::sync::CancellationToken::new(),
        || Ok(()),
    )
    .await
    .unwrap();
    // 第一次查询收到应答时开始等令牌，第二次发出时本地接收仍在排队。
    for _ in 0..2 {
        let job = start(&node);
        until(|| bw.control_usage(Down).waiting == 1 && b.h.network().usage().kad_queries == 1)
            .await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::NoRoute);
        tokio::time::resume();
        assert_eq!(node.contacts().unwrap(), [entry(SEED, seed.local_addr())]);
    }
    node.shutdown().await;
    assert_eq!(bw.control_usage(Down).waiting, 0);
    seed.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn real_timeouts_evict_a_verified_node_but_unsolicited_replies_cannot_restore_it() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let seed = Node::bind(&a.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let node = bind(&b, vec![seed.local_addr()]).await;
    node.bootstrap(deadline()).await.unwrap();
    seed.shutdown().await;
    let silent = UdpSocket::bind(seed.local_addr()).await.unwrap();
    for remaining in [1, 0] {
        let job = start(&node);
        assert_eq!(recv(&silent, &node).await, find(LOCAL, SEED));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::NoRoute);
        tokio::time::resume();
        assert_eq!(node.contacts().unwrap().len(), remaining);
    }
    send(&silent, &node, &found(&find(LOCAL, SEED), &[])).await;
    send(&silent, &node, &bootstrap(SEED, &[])).await;
    send(&silent, &node, &[0xe4, 0x60]).await;
    assert_eq!(recv(&silent, &node).await[1], 0x61);
    assert!(node.contacts().unwrap().is_empty());
    let job = start(&node);
    assert_eq!(recv(&silent, &node).await, [0xe4, 1]);
    node.shutdown().await;
    assert_eq!(job.await.unwrap().unwrap_err(), Ed2kError::Cancelled);
    a.close().await;
    b.close().await;
}
