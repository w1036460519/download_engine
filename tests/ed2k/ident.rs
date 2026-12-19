//! SecureIdent 只影响当前文件连接的信用索引。复用回环引擎、真实持久化和独立线格式。
use super::*;
use download_kernel::ed2k::{IdentState, PeerCrypt, enable_secure_ident};

pub(crate) async fn enable(f: &Fixture) -> Hash {
    enable_secure_ident(&f.h, f.dir.path().join("identity"))
        .await
        .unwrap()
}

#[tokio::test]
async fn opt_in_is_stable_and_never_replaces_a_damaged_identity() {
    let f = Fixture::new().await;
    let key = f.dir.path().join("identity");
    assert!(!key.exists());
    assert_eq!(
        enable_secure_ident(&f.h, "relative").await,
        Err(Error::InvalidInput.into())
    );
    let (first, again) = tokio::join!(enable(&f), enable(&f));
    assert_eq!(first, again);
    assert_ne!(first, [0; 16]);
    assert_eq!((first[5], first[14]), (14, 111));
    let other = f.dir.path().join("other");
    assert_eq!(
        enable_secure_ident(&f.h, &other).await,
        Err(Error::Conflict.into())
    );
    assert!(!other.exists());
    let f = Fixture::open(f.close().await).await;
    assert_eq!(enable(&f).await, first);
    let f = Fixture::open(f.close().await).await;
    fs::write(&key, b"invalid").unwrap();
    assert_eq!(
        enable_secure_ident(&f.h, &key).await,
        Err(Error::InvalidStore.into())
    );
    assert_eq!(fs::read(&key).unwrap(), b"invalid");
    f.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn private_file_permissions_and_symlink_are_checked_before_loading() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let f = Fixture::new().await;
    let key = f.dir.path().join("identity");
    enable(&f).await;
    assert_eq!(fs::metadata(&key).unwrap().permissions().mode() & 0o077, 0);
    let f = Fixture::open(f.close().await).await;
    let link = f.dir.path().join("alias");
    symlink(&key, &link).unwrap();
    assert!(enable_secure_ident(&f.h, link).await.is_err());
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        enable_secure_ident(&f.h, &key).await,
        Err(Error::InvalidStore.into())
    );
    f.close().await;
}

#[tokio::test]
async fn two_engines_negotiate_over_obfuscation_and_transfer_a_verified_file() {
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let data = b"proof and file frames";
    let get = a.small(data).await;
    let share = seed(&b, data).await;
    let (alice, bob) = tokio::join!(enable(&a), enable(&b));
    let cfg = Config {
        user_hash: alice,
        expected_user: Some(bob),
        crypt: PeerCrypt::Required,
        ..config()
    };
    let seed_cfg = Config {
        user_hash: bob,
        expected_user: Some(alice),
        ..cfg
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let until = Instant::now() + TIME;
    let send = async {
        let (s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        share.accept(s, seed_cfg, until).await
    };
    let bw = a.h.bandwidth();
    bw.set_limit(Scope::Direction(Down), download_kernel::Limit::Blocked);
    let verify = async {
        wait_verified(&get, &share).await;
        assert_eq!(bw.usage(Scope::Combined).transferred, 0);
        bw.set_limit(Scope::Direction(Down), download_kernel::Limit::Unlimited);
    };
    let (down, up, ()) = tokio::join!(
        get.connect(listener.local_addr().unwrap(), cfg, until),
        send,
        verify
    );
    down.unwrap();
    up.unwrap();
    assert_eq!(a.bytes(), data);
    assert!(share.peers().is_empty() && get.peers().is_empty());
    assert_eq!(
        b.h.snapshot(share.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    a.close().await;
    b.close().await;
}

pub(crate) async fn wait_verified(get: &Task, share: &Task) {
    for task in [get, share] {
        timeout(common::TIME, async {
            loop {
                if let Some((source, _)) = task.peers().first()
                    && matches!(task.identification(*source), Some(IdentState::Verified(_)))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

fn tagged_hello(user: Hash, versions: u8) -> Vec<u8> {
    let mut msg = hello_extended(false, 0, user);
    let p = msg.windows(4).position(|b| b == [3, 1, 0, 0xfa]).unwrap();
    msg[p + 6] = versions;
    msg
}

async fn incoming(t: &Task, cfg: Config, versions: u8, enabled: bool) -> (TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    s.set_nodelay(true).unwrap();
    let (stream, _) = l.accept().await.unwrap();
    let task = t.clone();
    let job = tokio::spawn(async move { task.accept(stream, cfg, Instant::now() + TIME).await });
    s.write_all(&tagged_hello(cfg.expected_user.unwrap(), versions))
        .await
        .unwrap();
    let (p, op, body) = read(&mut s).await;
    assert_eq!((p, op), (BASE, 0x4c));
    assert_eq!(body[..16], cfg.user_hash);
    let pos = body.windows(4).position(|b| b == [3, 1, 0, 0xfa]).unwrap();
    assert_eq!(body[pos + 6] & 15, u8::from(enabled));
    (s, job)
}

async fn nonce(s: &mut TcpStream) -> [u8; 4] {
    let (p, op, request) = read(s).await;
    assert_eq!((p, op, request.len(), request[0]), (EXT, 0x87, 5, 2));
    assert_ne!(request[1..], [0; 4]);
    request[1..].try_into().unwrap()
}

async fn status(t: &Task, s: &mut TcpStream) -> IdentState {
    let root = digest(b"verified");
    s.write_all(&packet(BASE, 0x4f, &root)).await.unwrap();
    let mut body = root.to_vec();
    body.extend([0, 0]);
    assert_eq!(read(s).await, (BASE, 0x50, body));
    let peers = t.peers();
    assert_eq!(peers.len(), 1);
    t.identification(peers[0].0).unwrap()
}

async fn finish(t: &Task, mut s: TcpStream, job: Job) {
    let src = t.peers()[0].0;
    s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    timeout(TIME, job).await.unwrap().unwrap().unwrap();
    assert!(t.identification(src).is_none());
}

#[tokio::test]
async fn disabled_unmatched_and_v2_only_connections_have_no_credit_or_signature_response() {
    let f = Fixture::new().await;
    let t = seed(&f, b"verified").await;
    for i in 0..3 {
        let mut cfg = config();
        if i != 0 {
            let user = enable(&f).await;
            if i == 2 {
                cfg.user_hash = user;
            }
        }
        let (mut s, job) = incoming(&t, cfg, if i == 2 { 2 } else { 3 }, i == 2).await;
        s.write_all(&packet(EXT, 0x87, &[2, 1, 2, 3, 4]))
            .await
            .unwrap();
        assert_eq!(status(&t, &mut s).await, IdentState::Unavailable);
        finish(&t, s, job).await;
    }
    f.close().await;
}

fn prefixed(op: u8, bytes: &[u8]) -> Vec<u8> {
    let mut data = vec![bytes.len() as u8];
    data.extend(bytes);
    packet(EXT, op, &data)
}

#[tokio::test]
async fn credit_requires_fresh_proof_and_binds_both_user_and_key() {
    use rsa::{PrivateKey, pkcs8::EncodePublicKey};
    use sha1::Sha1;
    let f = Fixture::new().await;
    let t = seed(&f, b"verified").await;
    let user = enable(&f).await;
    let first = PrivateKey::new_unchecked(&mut getrandom::SysRng, 384).unwrap();
    let other = PrivateKey::new_unchecked(&mut getrandom::SysRng, 384).unwrap();
    let mut credit = None;
    let mut previous = Vec::new();
    for i in 0..5 {
        let key = if i == 4 { &other } else { &first };
        let cfg = Config {
            user_hash: user,
            expected_user: Some([if i == 3 { 3 } else { 2 }; 16]),
            ..config()
        };
        let (mut s, job) = incoming(&t, cfg, 3, true).await;
        let challenge = nonce(&mut s).await;
        assert_eq!(status(&t, &mut s).await, IdentState::Pending);
        let public = key.as_public_key().to_public_key_der().unwrap();
        let pk = prefixed(0x85, public.as_bytes());
        let request = packet(EXT, 0x87, &[2, 0x78, 0x56, 0x34, 0x12]);
        let input = if i % 2 == 0 {
            [pk, request].concat()
        } else {
            [request, pk].concat()
        };
        for part in input.chunks(7) {
            s.write_all(part).await.unwrap();
        }
        let (p, op, data) = read(&mut s).await;
        assert_eq!((p, op, data.len()), (EXT, 0x85, 1 + usize::from(data[0])));
        assert!(data[0] <= 80);
        let (p, op, sig) = read(&mut s).await;
        assert_eq!((p, op, sig.len(), sig[0]), (EXT, 0x86, 49, 48));
        let mut signed = data[1..].to_vec();
        signed.extend(challenge);
        let signature = key.pkcs1v15_sign::<Sha1>(&signed).unwrap();
        let expected = if i == 2 { &previous } else { &signature };
        s.write_all(&prefixed(0x86, expected)).await.unwrap();
        let state = status(&t, &mut s).await;
        if i == 2 {
            assert_eq!(state, IdentState::Failed);
            // 同连接的第二份签名不能让已经失败的证明重新生效。
            s.write_all(&prefixed(0x86, &signature)).await.unwrap();
            assert_eq!(status(&t, &mut s).await, IdentState::Failed);
        } else {
            let IdentState::Verified(id) = state else {
                panic!("未通过当前连接的签名核对")
            };
            match i {
                0 => credit = Some(id),
                1 => assert_eq!(Some(id), credit),
                _ => assert_ne!(Some(id), credit),
            }
        }
        previous = signature;
        finish(&t, s, job).await;
    }
    f.close().await;
}

#[tokio::test]
async fn malformed_and_duplicate_controls_fail_once_without_suppressing_file_status() {
    let f = Fixture::new().await;
    let task = seed(&f, b"verified").await;
    let cfg = Config {
        user_hash: enable(&f).await,
        ..config()
    };
    let challenge = packet(EXT, 0x87, &[1, 9, 0, 0, 0]);
    let before = f.h.network().sources(task.id());
    for bad in [
        packet(EXT, 0x87, &[2, 0, 0, 0, 0]),
        packet(EXT, 0x87, &[3, 1, 0, 0, 0]),
        packet(EXT, 0x87, &[2, 1]),
        prefixed(0x85, &[0; 81]),
        prefixed(0x85, &[0; 79]),
        packet(EXT, 0x85, &[3, 1, 2]),
        prefixed(0x86, &[1; 48]),
        [challenge.clone(), challenge.clone()].concat(),
    ] {
        let (mut s, job) = incoming(&task, cfg, 1, true).await;
        nonce(&mut s).await;
        s.write_all(&bad).await.unwrap();
        assert_eq!(status(&task, &mut s).await, IdentState::Failed);
        finish(&task, s, job).await;
        assert_eq!(f.h.network().sources(task.id()), before);
    }
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.uploaded, 0);
    f.close().await;
}

#[tokio::test]
async fn proof_expiry_is_independent_of_file_activity_and_pause_revokes_a_partial_frame() {
    let f = Fixture::new().await;
    let t = seed(&f, b"verified").await;
    let cfg = Config {
        user_hash: enable(&f).await,
        idle_timeout: Duration::from_secs(5),
        ..config()
    };
    let (mut s, job) = incoming(&t, cfg, 1, true).await;
    nonce(&mut s).await;
    for expected in [IdentState::Pending, IdentState::Failed] {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
        assert_eq!(status(&t, &mut s).await, expected);
    }
    finish(&t, s, job).await;
    let before = f.h.network().sources(t.id());
    let (mut s, job) = incoming(&t, cfg, 1, true).await;
    nonce(&mut s).await;
    let bw = f.h.bandwidth();
    let n = bw.control_usage(Down).bytes.transferred;
    let request = packet(EXT, 0x87, &[2, 1, 2, 3, 4]);
    s.write_all(&request[..8]).await.unwrap();
    timeout(common::TIME, async {
        while bw.control_usage(Down).bytes.transferred == n {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let src = t.peers()[0].0;
    let receipt =
        f.h.submit(Command::Pause(Target::Task(t.id())))
            .await
            .unwrap();
    timeout(common::TIME, receipt.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.await.unwrap(), Err(Ed2kError::Cancelled));
    assert!(t.identification(src).is_none());
    assert_eq!(f.h.network().sources(t.id()), before);
    f.close().await;
}
