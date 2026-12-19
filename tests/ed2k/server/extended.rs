//! Server 能力、来源身份和 Peer 混淆独立验证。测试服务器按线上格式构造可变长记录。
use super::*;
use download_kernel::{
    ed2k::{PeerCrypt, server::Policy},
    network::NetworkError,
};

async fn query_extended(s: &mut TcpStream, data: &[u8]) {
    let mut expected = digest(data).to_vec();
    expected.extend((data.len() as u32).to_le_bytes());
    assert_eq!(read(s).await, (BASE, 0x23, expected));
}

fn record(addr: SocketAddrV4, options: u8, user: Option<Hash>) -> Vec<u8> {
    let mut r = addr.ip().octets().to_vec();
    r.extend(addr.port().to_le_bytes());
    r.push(options);
    if let Some(u) = user {
        r.extend(u);
    }
    r
}

fn answer(data: &[u8], records: &[Vec<u8>]) -> Vec<u8> {
    let mut body = digest(data).to_vec();
    body.push(records.len() as u8);
    body.extend(records.concat());
    packet(BASE, 0x44, &body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_records_drive_a_verified_transfer_to_a_peer_requiring_obfuscation() {
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let data = b"extended source to verified bytes";
    let (task, share) = (a.small(data).await, seed(&b, data).await);
    let (l, p) = (listen().await, listen().await);
    let c = Client::start(&a.h, settings(&l)).await.unwrap();
    let mut s = authorized(&l, &c, 0x400).await;
    let tracked = c.track(&task, local()).await.unwrap();
    query_extended(&mut s, data).await;
    let peer = address(&p);
    let conflict = "127.0.0.2:4662".parse().unwrap();
    let records = [
        record(peer, 0x08, None),
        record(peer, 0x87, Some([2; 16])),
        record(peer, 0, None),
        record(conflict, 0x81, Some([3; 16])),
        record(conflict, 7, None),
        record(conflict, 0x87, Some([4; 16])),
        record(conflict, 1, None),
        record("77.0.0.0:4662".parse().unwrap(), 7, None),
        record("77.0.0.0:4663".parse().unwrap(), 0, None),
        record("127.0.0.3:4662".parse().unwrap(), 0x83, Some([1; 16])),
        record("127.0.0.4:4662".parse().unwrap(), 0x83, Some([0; 16])),
    ];
    for chunk in answer(data, &records).chunks(5) {
        s.write_all(chunk).await.unwrap();
    }
    let report = report(&tracked, |r| r.answered.is_some()).await;
    assert_eq!(report.peers.len(), 1);
    let item = &report.peers[0];
    assert_eq!(item.endpoint(), Endpoint::Direct(peer));
    assert_eq!(item.user_hash(), Some([2; 16]));
    assert_eq!(item.crypt_options(), Some(7));
    let deadline = Instant::now() + common::TIME;
    let wrong = Config {
        expected_user: Some([5; 16]),
        ..config()
    };
    assert!(
        task.candidates(wrong, Some(&tracked), None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        tracked.connect(item, wrong, deadline).await,
        Err(Ed2kError::Handshake)
    );
    let disabled = Config {
        crypt: PeerCrypt::Disabled,
        ..config()
    };
    assert_eq!(
        tracked.connect(item, disabled, deadline).await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(a.h.network().usage().recent_dials, 1);
    let cfg = Config {
        expected_user: None,
        ..config()
    };
    let candidate = task
        .candidates(cfg, Some(&tracked), None)
        .unwrap()
        .pop()
        .unwrap();
    let send = async {
        let stream = timeout(common::TIME, p.accept()).await.unwrap().unwrap().0;
        let cfg = Config {
            user_hash: [2; 16],
            expected_user: Some([1; 16]),
            port: peer.port().try_into().unwrap(),
            crypt: PeerCrypt::Required,
            ..config()
        };
        share.accept(stream, cfg, deadline).await
    };
    let (up, down) = tokio::join!(send, candidate.connect(deadline));
    down.unwrap();
    up.unwrap();
    assert_eq!(a.bytes(), data);
    assert_eq!(
        b.h.snapshot(share.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    c.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn login_policy_selects_query_and_id_change_rechecks_the_large_file_capability() {
    for (crypt, flags, op) in [
        (PeerCrypt::Disabled, 0x111_u32, 0x19),
        (PeerCrypt::Preferred, 0x711, 0x23),
    ] {
        let f = Fixture::new().await;
        let l = listen().await;
        let policy = Policy {
            peer_crypt: crypt,
            ..Default::default()
        };
        let c = Client::start_with_policy(&f.h, settings(&l), policy)
            .await
            .unwrap();
        let mut s = timeout(common::TIME, l.accept()).await.unwrap().unwrap().0;
        let (_, _, login) = read(&mut s).await;
        assert_eq!(&login[login.len() - 4..], &flags.to_le_bytes());
        s.write_all(&packet(BASE, 0x40, &[22, 0, 0, 0, 0, 4, 0, 0]))
            .await
            .unwrap();
        assert!(!online(&c).await.obfuscated);
        let size = (1_u64 << 32) + 73;
        let hash = [8; 16];
        let t = f.add(&url(size, hash)).await;
        let tracked = c.track(&t, local()).await.unwrap();
        assert!(tracked.report().unwrap().unsupported_size);
        quiet(&mut s).await;
        s.write_all(&packet(BASE, 0x40, &[22, 0, 0, 0, 0, 5, 0, 0]))
            .await
            .unwrap();
        let mut body = hash.to_vec();
        body.extend([0; 4]);
        body.extend(size.to_le_bytes());
        assert_eq!(read(&mut s).await, (BASE, op, body));
        c.shutdown().await;
        f.close().await;
    }
}

#[tokio::test]
async fn low_id_requires_the_advertised_user_and_refuses_plain_callback() {
    let f = Fixture::new().await;
    let data = b"callback";
    let task = f.small(data).await;
    let (l, p) = (listen().await, listen().await);
    let cfg = Config {
        port: address(&p).port().try_into().unwrap(),
        expected_user: None,
        ..config()
    };
    let c = Client::start(
        &f.h,
        Settings {
            port: cfg.port,
            ..settings(&l)
        },
    )
    .await
    .unwrap();
    let mut s = login_at(&l, cfg.port.get()).await;
    s.write_all(&packet(BASE, 0x40, &[127, 0, 0, 1, 0, 4, 0, 0]))
        .await
        .unwrap();
    assert!(!online(&c).await.low_id());
    let tracked = c.track(&task, local()).await.unwrap();
    query_extended(&mut s, data).await;
    let low = record("77.0.0.0:4662".parse().unwrap(), 0x87, Some([2; 16]));
    s.write_all(&answer(data, &[low])).await.unwrap();
    let peers = report(&tracked, |r| r.answered.is_some()).await.peers;
    let peer = &peers[0];
    assert_eq!(
        peer.endpoint(),
        Endpoint::LowId {
            server: address(&l),
            id: 77,
            port: 4662
        }
    );
    let deadline = Instant::now() + common::TIME;
    for (config, error) in [
        (
            Config {
                expected_user: Some([9; 16]),
                ..cfg
            },
            Ed2kError::Handshake,
        ),
        (
            Config {
                crypt: PeerCrypt::Disabled,
                ..cfg
            },
            Ed2kError::Capability,
        ),
    ] {
        assert_eq!(
            tracked
                .callback(peer, config, deadline, std::future::pending())
                .await,
            Err(error)
        );
    }
    quiet(&mut s).await;
    let incoming = async { p.accept().await.map(|(stream, _)| stream) };
    let forward = async {
        assert_eq!(
            read(&mut s).await,
            (BASE, 0x1c, 77_u32.to_le_bytes().to_vec())
        );
        let mut plain = TcpStream::connect(address(&p)).await.unwrap();
        plain.write_all(&[BASE]).await.unwrap();
        rejected(&mut plain).await;
    };
    let (result, ()) = tokio::join!(tracked.callback(peer, cfg, deadline, incoming), forward);
    assert_eq!(result, Err(Ed2kError::Capability));
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn invalid_extended_records_are_rejected_as_one_frame_and_old_grants_expire() {
    let addr = "127.0.0.1:4662".parse().unwrap();
    let valid = record(addr, 0x83, Some([2; 16]));
    for bad in [
        record(addr, 0x81, None),
        record(addr, 0x08, Some([9; 16])),
        record(addr, 4, None),
    ] {
        let f = Fixture::new().await;
        let l = listen().await;
        let data = b"old";
        let task = f.small(data).await;
        let c = Client::start(&f.h, settings(&l)).await.unwrap();
        let mut s = authorized(&l, &c, 0x400).await;
        let tracking = c.track(&task, local()).await.unwrap();
        query_extended(&mut s, data).await;
        s.write_all(&answer(data, std::slice::from_ref(&valid)))
            .await
            .unwrap();
        let old = report(&tracking, |r| r.answered.is_some())
            .await
            .peers
            .pop()
            .unwrap();
        s.write_all(&answer(data, &[valid.clone(), bad]))
            .await
            .unwrap();
        wait(&c, |s| {
            matches!(
                s,
                State::Waiting {
                    reason: Ed2kError::Wire,
                    ..
                }
            )
        })
        .await;
        assert!(tracking.report().unwrap().peers.is_empty());
        assert_eq!(
            tracking
                .connect(&old, config(), Instant::now() + common::TIME)
                .await,
            Err(Ed2kError::Network(NetworkError::Policy))
        );
        c.shutdown().await;
        f.close().await;
    }
}
