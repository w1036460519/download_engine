//! 独立实现服务端协商，仅使用内核公开接口。固定测试私钥、公钥，逐字节核对流边界。
use super::*;
use crate::obfuscation::frame;
use crypto_bigint::{U128, U768, const_monty_params, modular::ConstMontyForm};
use download_kernel::{
    ControlBudget,
    ed2k::{PeerCrypt, server::Policy},
    network::NetworkError,
};
use md5::{Digest, Md5};
use rc4::{KeyInit, Rc4, StreamCipher};

const_monty_params!(
    Modulus,
    U768,
    "F2BF52C55F587ADD5371A936E886EB3C6217A33EC34CB40DC73A41A643AFFCE721FC286366535BDBCE259F2286DA4A91B207CBAA5255D4F61CCEAED45AD5E0747DF7781828105F340F762387F88B289142FB42688F05150F548B5F436AF70DF3"
);
type Field = ConstMontyForm<Modulus, { U768::LIMBS }>;
const PUBLIC: &str = "141b855c274474d3f9514dc2bc43c06741c43b6155f54d5c85f014ec78f07f3b73cde3b7396574227b6c8d6fd7dcd0e83b40688afe99377f49414c762b48f774b07c6a8872c02af27093f3f1f54fe8cc59b07685a70ef4b3bc5c8e2d925d41ec";

fn policy(server: &TcpListener, remote: &TcpListener) -> Policy {
    Policy {
        obfuscated_ports: [(address(server), address(remote).port().try_into().unwrap())].into(),
        require_obfuscation: true,
        peer_crypt: PeerCrypt::Required,
    }
}

async fn prelude(l: &TcpListener) -> (TcpStream, [u8; 96], usize) {
    timeout(common::TIME, async {
        let mut s = l.accept().await.unwrap().0;
        assert!(![0xe3, 0xc5, 0xd4].contains(&s.read_u8().await.unwrap()));
        let mut public = [0; 96];
        s.read_exact(&mut public).await.unwrap();
        let n = s.read_u8().await.unwrap() as usize;
        assert!(n <= 15);
        s.read_exact(&mut [0; 15][..n]).await.unwrap();
        (s, public, 98 + n)
    })
    .await
    .unwrap()
}

fn keys(client: &[u8; 96]) -> (Rc4, Rc4) {
    let private = U128::from_be_hex("19abc3275ff0c1d75691337427ee1b08");
    let secret = Field::new(&U768::from_be_slice(client))
        .pow(&private)
        .retrieve()
        .to_be_bytes();
    let direction = |tag| {
        let mut key = secret.to_vec();
        key.push(tag);
        let mut c = Rc4::new_from_slice(&Md5::digest(key)).unwrap();
        c.apply_keystream(&mut [0; 1024]);
        c
    };
    (direction(34), direction(203))
}

async fn acknowledge(s: &mut TcpStream, rx: &mut Rc4) -> usize {
    timeout(common::TIME, async {
        let mut header = [0; 6];
        s.read_exact(&mut header).await.unwrap();
        rx.apply_keystream(&mut header);
        assert_eq!(header[..5], [0xc4, 0x6f, 0x5e, 0x83, 0]);
        let mut pad = vec![0; header[5] as usize];
        assert!(pad.len() <= 15);
        s.read_exact(&mut pad).await.unwrap();
        rx.apply_keystream(&mut pad);
        6 + pad.len()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn fragmented_dh_pipelined_status_and_encrypted_query_share_the_control_budget() {
    let f = Fixture::new().await;
    let (server, remote) = (listen().await, listen().await);
    let c = Client::start_with_policy(&f.h, settings(&server), policy(&server, &remote))
        .await
        .unwrap();
    let (mut s, public, sent) = prelude(&remote).await;
    assert_eq!(c.snapshot(), State::Negotiating(address(&remote)));
    let (mut rx, mut tx) = keys(&public);
    let mut data = vec![0xc4, 0x6f, 0x5e, 0x83, 0, 0, 255];
    data.extend(0..255);
    data.extend(packet(BASE, 0x34, &[7, 0, 0, 0, 33, 0, 0, 0]));
    tx.apply_keystream(&mut data);
    let mut reply = hex::decode(PUBLIC).unwrap();
    reply.extend(data);
    for part in reply.chunks(23) {
        s.write_all(part).await.unwrap();
    }
    let ack = acknowledge(&mut s, &mut rx).await;
    let login = frame(&mut s, &mut rx).await;
    assert_eq!(login[5], 1);
    assert_eq!(login[6..22], [1; 16]);
    assert_eq!(login[login.len() - 8..], [3, 1, 0, 0x20, 0x11, 15, 0, 0]);
    let mut assigned = packet(BASE, 0x40, &[11, 0, 0, 1, 0, 4, 0, 0]);
    tx.apply_keystream(&mut assigned);
    s.write_all(&assigned).await.unwrap();
    let session = online(&c).await;
    assert!(session.obfuscated);
    assert_eq!(session.server, address(&server));
    assert_eq!(session.remote, address(&remote));
    assert_eq!(
        session.statistics,
        Some(Statistics {
            users: 7,
            files: 33
        })
    );
    let task = f.small(b"test").await;
    let tracked = c.track(&task, local()).await.unwrap();
    let q = frame(&mut s, &mut rx).await;
    let hash = digest(b"test");
    let mut expected = hash.to_vec();
    expected.extend(4_u32.to_le_bytes());
    assert_eq!(q, packet(BASE, 0x23, &expected));
    // 部分服务器会给扩展查询返回普通应答，不能凭此猜测用户或拨回任一 Server 端口。
    let mut answer = found(
        hash,
        &[
            ([127, 0, 0, 1], address(&server).port()),
            ([127, 0, 0, 1], address(&remote).port()),
            ([127, 0, 0, 2], 4662),
        ],
    );
    tx.apply_keystream(&mut answer);
    s.write_all(&answer).await.unwrap();
    let r = report(&tracked, |r| r.answered.is_some()).await;
    assert_eq!(r.peers.len(), 1);
    let p = &r.peers[0];
    assert_eq!((p.user_hash(), p.crypt_options()), (None, None));
    let deadline = Instant::now() + common::TIME;
    assert_eq!(
        tracked.connect(p, config(), deadline).await,
        Err(Error::Conflict.into())
    );
    let cfg = Config {
        crypt: PeerCrypt::Required,
        expected_user: None,
        ..config()
    };
    assert_eq!(
        tracked.connect(p, cfg, deadline).await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(f.h.network().usage().recent_dials, 1);
    let bw = f.h.bandwidth();
    assert_eq!(
        bw.control_usage(Down).bytes.transferred,
        (reply.len() + assigned.len() + answer.len()) as u128
    );
    assert_eq!(
        bw.control_usage(Upload).bytes.transferred,
        (sent + ack + login.len() + q.len()) as u128
    );
    assert_eq!(bw.usage(Scope::Combined).transferred, 0);
    c.shutdown().await;
    eof(&mut s).await;
    f.close().await;
}

#[tokio::test]
async fn invalid_or_truncated_handshake_never_reveals_login_or_dials_plain_port() {
    for case in 0..4 {
        let f = Fixture::new().await;
        let (server, remote) = (listen().await, listen().await);
        let c = Client::start_with_policy(&f.h, settings(&server), policy(&server, &remote))
            .await
            .unwrap();
        let (mut s, public, sent) = prelude(&remote).await;
        let mut reply = hex::decode(PUBLIC).unwrap();
        if case == 0 {
            reply.fill(0);
        } else {
            let mut msg = vec![0xc4, 0x6f, 0x5e, 0x83, 0, 0, 0];
            match case {
                1 => msg[0] ^= 1,
                2 => msg[5] = 1,
                _ => msg[6] = 1,
            }
            keys(&public).1.apply_keystream(&mut msg);
            reply.extend(msg);
        }
        s.write_all(&reply).await.unwrap();
        s.shutdown().await.unwrap();
        eof(&mut s).await;
        let State::Waiting {
            server: waiting,
            reason,
            ..
        } = wait(&c, |s| matches!(s, State::Waiting { .. })).await
        else {
            unreachable!()
        };
        assert_eq!(waiting, address(&remote));
        if case < 3 {
            assert_eq!(reason, Ed2kError::Handshake);
        }
        assert_eq!(
            f.h.bandwidth().control_usage(Upload).bytes.transferred,
            sent as u128
        );
        assert_eq!(f.h.network().usage().recent_dials, 1);
        assert!(
            timeout(Duration::from_millis(15), server.accept())
                .await
                .is_err()
        );
        c.shutdown().await;
        f.close().await;
    }
}

#[tokio::test]
async fn strict_mapping_and_actual_port_are_checked_before_registration_or_dial() {
    let f = Fixture::new().await;
    let (server, remote) = (listen().await, listen().await);
    let mut cfg = settings(&server);
    let strict = Policy {
        require_obfuscation: true,
        ..Default::default()
    };
    for invalid in [strict, policy(&remote, &server)] {
        assert!(matches!(
            Client::start_with_policy(&f.h, cfg.clone(), invalid).await,
            Err(Ed2kError::Kernel(Error::InvalidInput))
        ));
    }
    let mut mixed = cfg.clone();
    mixed.servers.push(address(&remote));
    let mut mapping = policy(&server, &remote);
    mapping.require_obfuscation = false;
    assert!(matches!(
        Client::start_with_policy(&f.h, mixed, mapping).await,
        Err(Ed2kError::Kernel(Error::InvalidInput))
    ));
    let approved = address(&server);
    cfg.allow = Arc::new(move |a| a == approved);
    let c = Client::start_with_policy(&f.h, cfg, policy(&server, &remote))
        .await
        .unwrap();
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Network(NetworkError::Policy),
                ..
            }
        )
    })
    .await;
    assert_eq!(f.h.network().usage().recent_dials, 0);
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn minimum_budget_pause_and_resume_replace_partial_handshake_and_private_state() {
    let f = Fixture::new().await;
    let (server, remote) = (listen().await, listen().await);
    let set = |max: u32| {
        f.h.bandwidth()
            .set_control(
                Upload,
                ControlBudget {
                    bytes_per_second: 100000.try_into().unwrap(),
                    burst_bytes: 1024.try_into().unwrap(),
                    max_message: max.try_into().unwrap(),
                    messages_per_second: 1000.try_into().unwrap(),
                    burst_messages: 10.try_into().unwrap(),
                    max_waiters: 4.try_into().unwrap(),
                },
            )
            .unwrap()
    };
    set(97);
    let c = Client::start_with_policy(&f.h, settings(&server), policy(&server, &remote))
        .await
        .unwrap();
    wait(&c, |s| matches!(s, State::Waiting { .. })).await;
    assert_eq!(f.h.network().usage().recent_dials, 0);
    set(98);
    elapse(2).await;
    let (mut s, first, sent) = prelude(&remote).await;
    assert_eq!(sent, 98);
    s.write_all(&[11; 37]).await.unwrap();
    command(&f, Command::Pause(Target::All)).await;
    wait(&c, |s| matches!(s, State::Paused)).await;
    rejected(&mut s).await;
    assert_eq!(f.h.network().usage().dialing, 0);
    command(&f, Command::Resume(Target::All)).await;
    let (mut s, second, _) = prelude(&remote).await;
    assert_ne!(first, second);
    c.shutdown().await;
    eof(&mut s).await;
    f.close().await;
}

#[tokio::test]
async fn strict_failover_uses_only_the_next_approved_stream_and_keeps_it_encrypted() {
    let f = Fixture::new().await;
    let (first, second) = (listen().await, listen().await);
    let (one, two) = (listen().await, listen().await);
    let mut settings = settings(&first);
    settings.servers.push(address(&second));
    settings.keep_alive = Some(Duration::from_secs(60));
    let mut policy = policy(&first, &one);
    policy
        .obfuscated_ports
        .insert(address(&second), address(&two).port().try_into().unwrap());
    let c = Client::start_with_policy(&f.h, settings, policy)
        .await
        .unwrap();
    let (mut s, original, _) = prelude(&one).await;
    s.write_all(&[0xff; 96]).await.unwrap();
    eof(&mut s).await;
    let (mut s, next, _) = prelude(&two).await;
    assert_ne!(original, next);
    let (mut rx, mut tx) = keys(&next);
    let mut header = [0xc4, 0x6f, 0x5e, 0x83, 0, 0, 0];
    tx.apply_keystream(&mut header);
    s.write_all(&hex::decode(PUBLIC).unwrap()).await.unwrap();
    s.write_all(&header).await.unwrap();
    acknowledge(&mut s, &mut rx).await;
    assert_eq!(frame(&mut s, &mut rx).await[5], 1);
    let mut id = packet(BASE, 0x40, &127u32.to_le_bytes());
    tx.apply_keystream(&mut id);
    s.write_all(&id).await.unwrap();
    let session = online(&c).await;
    assert_eq!(session.server, address(&second));
    assert_eq!(session.remote, address(&two));
    assert!(session.low_id() && session.obfuscated);
    assert_eq!(f.h.network().usage().recent_dials, 2);
    elapse(61).await;
    assert_eq!(frame(&mut s, &mut rx).await, packet(BASE, 0x15, &[0; 4]));
    c.shutdown().await;
    eof(&mut s).await;
    f.close().await;
}
