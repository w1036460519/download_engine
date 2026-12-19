//! Server 与控制器、网络准入和带宽预算的联动。
use super::*;
use download_kernel::{
    ControlBudget, Protocol,
    network::{NetworkError, Policy, Proxy},
};

#[tokio::test]
async fn engine_reserves_callbacks_and_charges_a_single_physical_ip() {
    let f = Fixture::new().await;
    let l = listen().await;
    let net = f.h.network();
    let mut limits = common::limits();
    limits.connections = 1;
    limits.inbound = 1;
    limits.callback_reserve = 1;
    limits.per_ip = 1;
    net.configure(limits, Policy::default()).unwrap();
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Network(NetworkError::Capacity),
                ..
            }
        )
    })
    .await;
    assert_eq!(net.usage().recent_dials, 0);
    assert!(matches!(
        Client::start(&f.h, settings(&l)).await,
        Err(Ed2kError::Network(NetworkError::Capacity))
    ));
    limits.connections = 3;
    limits.inbound = 3;
    net.configure(limits, Policy::default()).unwrap();
    let mut s = login(&l).await;
    assert!(matches!(
        net.inbound(address(&l).into(), None),
        Err(NetworkError::Capacity)
    ));
    s.write_all(&packet(BASE, 0x40, &[7; 4])).await.unwrap();
    online(&c).await;
    assert!(matches!(
        net.inbound("[::ffff:127.0.0.1]:1234".parse().unwrap(), None),
        Err(NetworkError::Capacity)
    ));
    let other = net
        .inbound("127.0.0.2:1234".parse().unwrap(), None)
        .unwrap();
    assert!(matches!(
        net.inbound("127.0.0.3:1234".parse().unwrap(), None),
        Err(NetworkError::Capacity)
    ));
    let copy = c.clone();
    drop(c);
    assert!(net.usage().ed2k_server);
    copy.shutdown().await;
    let _same = net.inbound(address(&l).into(), None).unwrap();
    drop(other);
    drop(_same);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn task_pause_preserves_server_protocol_and_global_pause_drain_it_before_reply() {
    let f = Fixture::new().await;
    let l = listen().await;
    let task = f.small(b"hello").await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let (mut s, first) = accept(&l, &c).await;
    command(&f, Command::Sharing(task.id(), false)).await;
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    command(&f, Command::Remove(task.id())).await;
    command(&f, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    assert_eq!(c.snapshot(), State::Online(first));
    // 半帧不能拖延暂停回执。
    s.write_all(&packet(BASE, 0x34, &[0; 8])[..7])
        .await
        .unwrap();
    timeout(common::TIME, async {
        while f.h.bandwidth().control_usage(Down).messages.transferred < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let protocol = Target::Protocol(Protocol::Ed2k);
    command(&f, Command::Pause(protocol)).await;
    assert!(!f.h.network().usage().ed2k_server);
    wait(&c, |s| *s == State::Paused).await;
    eof(&mut s).await;
    command(&f, Command::Pause(Target::All)).await;
    command(&f, Command::Resume(protocol)).await;
    assert_eq!(c.snapshot(), State::Paused);
    command(&f, Command::Resume(Target::All)).await;
    let (mut s, second) = accept(&l, &c).await;
    assert_ne!(first.generation, second.generation);
    let mut sub = c.subscribe();
    assert_eq!(sub.next().await, Some(State::Online(second)));
    drop(c);
    assert_eq!(
        timeout(common::TIME, sub.next()).await.unwrap(),
        Some(State::Closed)
    );
    assert_eq!(sub.next().await, None);
    eof(&mut s).await;
    f.close().await;
}

#[tokio::test]
async fn restored_pause_precedes_first_dial_and_shutdown_drains_login() {
    let f = Fixture::new().await;
    let l = listen().await;
    command(&f, Command::Pause(Target::All)).await;
    let f = Fixture::open(f.close().await).await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    wait(&c, |s| *s == State::Paused).await;
    assert_eq!(f.h.network().usage().recent_dials, 0);
    command(&f, Command::Resume(Target::All)).await;
    let mut s = login(&l).await;
    timeout(common::TIME, f.h.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(!f.h.network().usage().ed2k_server);
    wait(&c, |s| *s == State::Closed).await;
    eof(&mut s).await;
    f.worker.await.unwrap();
}

#[tokio::test]
async fn reconfiguration_revokes_owner_and_never_reuses_old_authorization() {
    let f = Fixture::new().await;
    let l = listen().await;
    let net = f.h.network();
    for step in 0..4 {
        let c = Client::start(&f.h, settings(&l)).await.unwrap();
        let (mut s, _) = accept(&l, &c).await;
        let mut policy = Policy::default();
        match step {
            0 => {
                net.network_changed().unwrap();
            }
            1 => {
                f.h.set_online(false).await.unwrap();
            }
            2 => {
                policy.p2p = false;
                net.configure(common::limits(), policy).unwrap();
            }
            _ => {
                policy.proxy = Some(Proxy {
                    address: address(&l).into(),
                    profile: 1,
                });
                net.configure(common::limits(), policy).unwrap();
            }
        }
        wait(&c, |s| *s == State::Closed).await;
        assert!(!net.usage().ed2k_server);
        eof(&mut s).await;
        if step != 0 {
            assert!(matches!(
                Client::start(&f.h, settings(&l)).await,
                Err(Ed2kError::Network(NetworkError::Policy))
            ));
        }
        f.h.set_online(true).await.unwrap();
        net.configure(common::limits(), Policy::default()).unwrap();
        assert_eq!(c.snapshot(), State::Closed);
    }
    f.close().await;
}

#[tokio::test]
async fn login_waits_for_control_tokens_and_pause_removes_waiter_without_writing() {
    let f = Fixture::new().await;
    let l = listen().await;
    let bw = f.h.bandwidth();
    let budget = ControlBudget {
        bytes_per_second: 1.try_into().unwrap(),
        burst_bytes: 69.try_into().unwrap(),
        max_message: 69.try_into().unwrap(),
        messages_per_second: 10.try_into().unwrap(),
        burst_messages: 1.try_into().unwrap(),
        max_waiters: 1.try_into().unwrap(),
    };
    // 先让旧桶补满，热改后用尽全部突发容量，保证下一个登录必须排队。
    time::sleep(Duration::from_millis(2)).await;
    bw.set_control(Upload, budget).unwrap();
    timeout(
        common::TIME,
        bw.control_message(
            Upload,
            69,
            &tokio_util::sync::CancellationToken::new(),
            || Ok(()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let (mut s, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
    timeout(common::TIME, async {
        while bw.control_usage(Upload).waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    command(&f, Command::Pause(Target::All)).await;
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    assert_eq!(bw.control_usage(Upload).bytes.transferred, 69);
    eof(&mut s).await;
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn invalid_server_config_is_rejected_before_reserving_or_dialing() {
    let f = Fixture::new().await;
    let l = listen().await;
    for case in 0..6 {
        let mut cfg = settings(&l);
        match case {
            0 => cfg.servers.clear(),
            1 => cfg.servers = vec![address(&l); 65],
            2 => cfg.servers[0].set_port(0),
            3 => cfg.servers[0] = "0.0.0.0:4661".parse().unwrap(),
            4 => cfg.keep_alive = Some(Duration::from_secs(1)),
            _ => cfg.user_hash = [0; 16],
        }
        assert!(matches!(
            Client::start(&f.h, cfg).await,
            Err(Ed2kError::Kernel(Error::InvalidInput))
        ));
    }
    assert_eq!(f.h.network().usage().recent_dials, 0);
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn insufficient_frame_budget_waits_locally_and_hot_update_unblocks_login() {
    let f = Fixture::new().await;
    let l = listen().await;
    let bw = f.h.bandwidth();
    let set = |direction, max: u32| {
        bw.set_control(
            direction,
            ControlBudget {
                bytes_per_second: 100000.try_into().unwrap(),
                burst_bytes: 1024.try_into().unwrap(),
                max_message: max.try_into().unwrap(),
                messages_per_second: 1000.try_into().unwrap(),
                burst_messages: 10.try_into().unwrap(),
                max_waiters: 4.try_into().unwrap(),
            },
        )
        .unwrap();
    };
    set(Down, 9);
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Kernel(Error::InvalidInput),
                ..
            }
        )
    })
    .await;
    set(Upload, 68);
    set(Down, 10);
    elapse(2).await;
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert_eq!(bw.control_usage(Upload).messages.transferred, 0);
    set(Upload, 69);
    elapse(2).await;
    let (_s, _) = accept(&l, &c).await;
    assert_eq!(bw.control_usage(Upload).messages.transferred, 1);
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn reduced_dial_limit_cancels_only_pending_login_and_capacity_recovers() {
    let f = Fixture::new().await;
    let l = listen().await;
    let net = f.h.network();
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = login(&l).await;
    let mut limits = common::limits();
    limits.dialing = 0;
    net.configure(limits, Policy::default()).unwrap();
    eof(&mut s).await;
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Network(NetworkError::Capacity),
                ..
            }
        )
    })
    .await;
    assert_eq!(net.usage().dialing, 0);
    limits.dialing = 1;
    net.configure(limits, Policy::default()).unwrap();
    let (_s, session) = accept(&l, &c).await;
    limits.dialing = 0;
    net.configure(limits, Policy::default()).unwrap();
    assert_eq!(c.snapshot(), State::Online(session));
    assert_eq!(net.usage().connected, 1);
    c.shutdown().await;
    f.close().await;
}
