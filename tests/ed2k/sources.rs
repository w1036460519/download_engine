//! 手工拼装 SX 报文。只有显式授权的候选可以进入下一次直连。
use super::*;
use download_kernel::{ed2k::Origin, network::NetworkError};
use std::{net::SocketAddrV4, sync::Arc};

fn local() -> download_kernel::ed2k::PeerPolicy {
    Arc::new(|addr| addr.ip().is_loopback())
}
fn settings() -> Config {
    Config {
        expected_user: None,
        ..config()
    }
}

fn greeting(answer: bool, user: u8, port: u16, version: u8, modern: bool) -> Vec<u8> {
    let mut data = if answer { vec![] } else { vec![16] };
    data.extend([user; 16]);
    data.extend(0u32.to_le_bytes());
    data.extend(port.to_le_bytes());
    data.extend(2u32.to_le_bytes());
    data.extend([3, 1, 0, 0xfa]);
    data.extend((u32::from(version) << 12).to_le_bytes());
    data.extend([3, 1, 0, 0xfe, 16, if modern { 4 } else { 0 }, 0, 0]);
    data.extend([0; 6]);
    packet(BASE, if answer { 0x4c } else { 1 }, &data)
}

fn entry(version: u8, id: [u8; 4], port: u16, user: u8, options: u8) -> Vec<u8> {
    let mut out = id.to_vec();
    if version >= 3 {
        out.reverse();
    }
    out.extend(port.to_le_bytes());
    out.extend([0; 6]);
    if version >= 2 {
        out.extend([user; 16]);
    }
    if version >= 4 {
        out.push(options);
    }
    out
}
fn answer(root: Hash, version: Option<u8>, rows: &[Vec<u8>]) -> Vec<u8> {
    let mut b: Vec<_> = version.into_iter().collect();
    b.extend(root);
    b.extend((rows.len() as u16).to_le_bytes());
    for row in rows {
        b.extend(row);
    }
    packet(EXT, if version.is_some() { 0x84 } else { 0x82 }, &b)
}

async fn begin(t: &Task, version: u8, modern: bool) -> (TcpStream, Job, u16) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    let t = t.clone();
    let job = tokio::spawn(async move { t.connect(a, config(), Instant::now() + TIME).await });
    let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    let (_, op, hello) = read(&mut s).await;
    assert_eq!(op, 1);
    assert!(
        hello
            .windows(8)
            .any(|w| w == [3, 1, 0, 0xfe, 0x90, 4, 0, 0])
    );
    s.write_all(&greeting(true, 2, a.port(), version, modern))
        .await
        .unwrap();
    (s, job, a.port())
}
async fn ask(t: &Task, root: Hash, version: u8, modern: bool) -> (TcpStream, Job) {
    let (mut s, job, _) = begin(t, version, modern).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await, (BASE, 0x54, root.to_vec()));
    let (tag, op, body) = read(&mut s).await;
    assert_eq!(tag, EXT);
    if modern {
        assert_eq!(op, 0x83);
        assert_eq!(body, [&[4, 0, 0][..], &root].concat());
    } else {
        assert_eq!(op, 0x81);
        assert_eq!(body, root);
    }
    (s, job)
}
async fn stop(s: TcpStream, job: Job) {
    drop(s);
    assert_eq!(
        job.await.unwrap(),
        Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof))
    );
}

pub(super) async fn refer(t: &Task, root: Hash, target: SocketAddrV4, flags: u8) {
    let (mut s, job) = ask(t, root, 3, true).await;
    let row = entry(4, target.ip().octets(), target.port(), 3, flags);
    s.write_all(&answer(root, Some(4), &[row])).await.unwrap();
    stop(s, job).await;
}

#[tokio::test]
async fn sx2_validates_layout_file_origin_and_user_before_explicit_dial() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let hash = digest(b"abc");
    let _access = t.source_exchange(config(), local()).await.unwrap();
    assert!(matches!(
        t.source_exchange(config(), local()).await,
        Err(Ed2kError::Kernel(Error::Busy))
    ));
    let (mut s, job) = ask(&t, hash, 3, true).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let ip = [127, 0, 0, 1];
    let bad = entry(4, ip, 4545, 9, 0);
    let mut messages = answer([0; 16], Some(4), std::slice::from_ref(&bad));
    messages.extend(answer(hash, None, std::slice::from_ref(&bad)));
    messages.extend(answer(hash, Some(5), std::slice::from_ref(&bad)));
    messages.extend(answer(hash, Some(4), &[bad[..28].to_vec()]));
    let valid = entry(4, ip, port, 3, 1);
    let rows = [
        entry(4, [0, 0, 0, 7], 5555, 4, 0), // Low ID
        entry(4, ip, 4555, 2, 0),           // 引荐方
        entry(4, ip, 4565, 1, 0),           // 本机用户
        entry(4, ip, 4575, 8, 4),           // 只置强制位，缺少支持位
        entry(4, [192, 0, 2, 1], 1234, 9, 0),
        valid.clone(),
        valid,
        entry(4, ip, 4888, 3, 0),
    ];
    messages.extend(answer(hash, Some(4), &rows));
    messages.extend(answer(hash, Some(4), &[bad]));
    s.write_all(&messages).await.unwrap();
    stop(s, job).await;
    assert_eq!(f.h.network().usage().recent_dials, 1);
    assert!(t.sources().is_empty());
    assert!(t.candidates(config(), None, None).unwrap().is_empty());
    let mut results = t.candidates(settings(), None, None).unwrap();
    assert_eq!(results.len(), 1);
    let item = results.pop().unwrap();
    assert_eq!(item.address().port(), port);
    assert_eq!(item.origins(), [Origin::Exchange]);
    let remote = async {
        let (mut p, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        assert_eq!(read(&mut p).await.1, 1);
        p.write_all(&hello_extended(true, 0, [3; 16]))
            .await
            .unwrap();
        identify(&mut p, hash).await;
        assert_eq!(read(&mut p).await.1, 0x54);
        p.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x47);
        p.write_all(&response(hash, 0, b"abc")).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x56);
    };
    let (r, ()) = tokio::join!(item.connect(Instant::now() + TIME), remote);
    r.unwrap();
    assert_eq!(f.bytes(), b"abc");
    assert!(t.candidates(settings(), None, None).unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn sx1_word_order_and_drop_revoke_for_all_four_layouts() {
    for version in 1..=4 {
        let f = Fixture::new().await;
        let t = f.small(b"abc").await;
        let hash = digest(b"abc");
        let access = t.source_exchange(config(), local()).await.unwrap();
        let (mut s, job) = ask(&t, hash, version, false).await;
        let row = entry(version, [127, 0, 0, 1], 4766, 3, 0);
        s.write_all(&answer(hash, None, &[row])).await.unwrap();
        stop(s, job).await;
        let item = t.candidates(settings(), None, None).unwrap().pop().unwrap();
        assert_eq!(item.address(), "127.0.0.1:4766".parse().unwrap());
        drop(access);
        assert!(item.origins().is_empty());
        assert_eq!(
            item.connect(Instant::now() + TIME).await.unwrap_err(),
            Ed2kError::Network(NetworkError::Policy)
        );
        f.close().await;
    }
}

#[tokio::test]
async fn pause_revokes_old_sx_and_reopening_does_not_reset_the_file_clock() {
    let f = Fixture::new().await;
    let t = f.small(b"abc").await;
    let access = t.source_exchange(config(), local()).await.unwrap();
    let hash = digest(b"abc");
    refer(&t, hash, "127.0.0.1:5894".parse().unwrap(), 0).await;
    let item = t.candidates(settings(), None, None).unwrap().pop().unwrap();
    for cmd in [
        Command::Pause(Target::Task(t.id())),
        Command::Resume(Target::Task(t.id())),
    ] {
        f.h.submit(cmd).await.unwrap().wait().await.unwrap();
    }
    assert!(item.origins().is_empty());
    drop(access);
    f.h.management().prepare_task(t.id()).await.unwrap();
    let _again = t.source_exchange(config(), local()).await.unwrap();
    let (mut s, job, _) = begin(&t, 3, true).await;
    identify(&mut s, hash).await;
    assert_eq!(read(&mut s).await.1, 0x54);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x47);
    s.write_all(&response(hash, 0, b"abc")).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x56);
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn sx_reply_only_lists_live_serving_peers_and_limits_repeat_requests() {
    let f = Fixture::new().await;
    let (t, root, _) = blocks::verified_high_tail(&f).await;
    let _access = t.source_exchange(settings(), local()).await.unwrap();
    let (mut s, job, port) = begin(&t, 3, true).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x4f);
    let mut status = root.to_vec();
    status.extend([0, 0]);
    s.write_all(&packet(BASE, 0x50, &status)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x54);
    assert_eq!(read(&mut s).await.1, 0x83);
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    // 读完并发的三个请求，关闭测试套接字时避免未读数据触发 TCP 重置。
    for _ in 0..3 {
        assert_eq!(read(&mut s).await.1, 0x47);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let stream = listener.accept().await.unwrap().0;
    let task = t.clone();
    let inbound =
        tokio::spawn(async move { task.accept(stream, settings(), Instant::now() + TIME).await });
    p.write_all(&greeting(
        false,
        7,
        listener.local_addr().unwrap().port(),
        3,
        true,
    ))
    .await
    .unwrap();
    assert_eq!(read(&mut p).await.1, 0x4c);
    let req = packet(EXT, 0x83, &[&[4, 0, 0][..], &root].concat());
    p.write_all(
        &[
            packet(EXT, 0x83, &[0; 19]),
            req.clone(),
            req,
            packet(BASE, 0x58, &root),
        ]
        .concat(),
    )
    .await
    .unwrap();
    let (tag, op, data) = read(&mut p).await;
    assert_eq!(
        packet(tag, op, &data),
        answer(root, Some(4), &[entry(4, [127, 0, 0, 1], port, 2, 0)])
    );
    assert_eq!(read(&mut p).await.1, 0x59);
    drop(p);
    inbound.await.unwrap().unwrap();
    stop(s, job).await;
    f.close().await;
}

#[tokio::test]
async fn sx2_requires_obfuscation_before_dial_and_binds_it_to_the_advertised_user() {
    use download_kernel::ed2k::PeerCrypt;
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let data = b"only the advertised user";
    let target = seed(&b, data).await;
    let task = a.small(data).await;
    let hash = digest(data);
    let _access = task.source_exchange(settings(), local()).await.unwrap();
    let (mut s, job) = ask(&task, hash, 3, true).await;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    s.write_all(&answer(
        hash,
        Some(4),
        &[entry(4, [127, 0, 0, 1], port, 3, 7)],
    ))
    .await
    .unwrap();
    stop(s, job).await;
    let peer = |crypt| {
        task.candidates(
            Config {
                crypt,
                ..settings()
            },
            None,
            None,
        )
        .unwrap()
        .pop()
        .unwrap()
    };
    let prior = a.h.network().usage().recent_dials;
    assert_eq!(
        peer(PeerCrypt::Disabled)
            .connect(Instant::now() + TIME)
            .await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(a.h.network().usage().recent_dials, prior);
    let server = async {
        let (stream, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
        let cfg = Config {
            port: port.try_into().unwrap(),
            user_hash: [3; 16],
            expected_user: Some([1; 16]),
            crypt: PeerCrypt::Required,
            ..config()
        };
        target.accept(stream, cfg, Instant::now() + TIME).await
    };
    let (got, served) = tokio::join!(
        peer(PeerCrypt::Supported).connect(Instant::now() + TIME),
        server
    );
    got.unwrap();
    served.unwrap();
    assert_eq!(a.bytes(), data);
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn runtime_uses_sx2_referral_while_first_peer_is_still_queued() {
    use crate::runtime as app;
    use download_kernel::runtime::{Ed2kConfig, Ed2kState};
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let initial = app::addr(&first);
    let target = app::addr(&other);
    let data = b"from exchange";
    let root = digest(data);
    let cfg = Ed2kConfig {
        connection: settings(),
        direct: vec![initial],
        exchange: true,
        ..app::settings()
    };
    let mut task = rt
        .add_ed2k(
            app::link(data),
            dir.path().join("out"),
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    let (mut s, _) = timeout(common::TIME, first.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read(&mut s).await.1, 1);
    s.write_all(&greeting(true, 2, initial.port(), 3, true))
        .await
        .unwrap();
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await.1, 0x54);
    assert_eq!(read(&mut s).await.1, 0x83);
    let row = entry(4, target.ip().octets(), target.port(), 3, 0);
    s.write_all(&answer(root, Some(4), &[row])).await.unwrap();
    let (mut t, _) = timeout(common::TIME, other.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read(&mut t).await.1, 1);
    t.write_all(&hello_extended(true, 0, [3; 16]))
        .await
        .unwrap();
    app::send(&mut t, data).await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    rt.shutdown().await.unwrap();
}
