//! 登录、查源和回调使用独立组帧。两端的真实 TCP 数据仍经连接池、限速器及校验层。
#[path = "callback/lifecycle.rs"]
mod lifecycle;
use super::*;
use download_kernel::network::{Failure, NetworkError, Path, Policy};
use std::future::pending;

const LOW: u32 = 0x0034_5678;
const HIGH: u32 = 0x0100_007f;

fn deadline() -> Instant {
    Instant::now() + common::TIME
}

fn listening(listener: &TcpListener) -> Config {
    Config {
        port: address(listener).port().try_into().unwrap(),
        ..config()
    }
}

async fn login_as(f: &Fixture, server: &TcpListener, cfg: Config, id: u32) -> (Client, TcpStream) {
    let client = Client::start(
        &f.h,
        Settings {
            port: cfg.port,
            user_hash: cfg.user_hash,
            ..settings(server)
        },
    )
    .await
    .unwrap();
    let (mut s, _) = timeout(common::TIME, server.accept())
        .await
        .unwrap()
        .unwrap();
    let (tag, op, frame) = read(&mut s).await;
    assert_eq!((tag, op), (BASE, 1));
    assert_eq!(&frame[..16], &cfg.user_hash);
    assert_eq!(&frame[20..22], &cfg.port.get().to_le_bytes());
    s.write_all(&packet(BASE, 0x40, &id.to_le_bytes()))
        .await
        .unwrap();
    assert_eq!(online(&client).await.id.get(), id);
    (client, s)
}

async fn discover(
    client: &Client,
    task: &Task,
    s: &mut TcpStream,
    data: &[u8],
    items: &[([u8; 4], u16)],
) -> (Tracking, Vec<download_kernel::ed2k::server::Peer>) {
    let tracked = client.track(task, local()).await.unwrap();
    query(s, digest(data), data.len() as u32).await;
    s.write_all(&found(digest(data), items)).await.unwrap();
    let r = report(&tracked, |r| r.answered.is_some()).await;
    (tracked, r.peers)
}

async fn accept_peer(l: &TcpListener) -> io::Result<TcpStream> {
    l.accept().await.map(|(s, _)| s)
}

pub(super) fn invitation(l: &TcpListener, user: Option<Hash>) -> Vec<u8> {
    let mut body = address(l).ip().octets().to_vec();
    body.extend(address(l).port().to_le_bytes());
    if let Some(hash) = user {
        body.push(1);
        body.extend(hash);
    }
    packet(BASE, 0x35, &body)
}

pub(super) fn low_hello(server: &TcpListener, id: u32) -> Vec<u8> {
    let mut buf = hello(false);
    buf[23..27].copy_from_slice(&id.to_le_bytes());
    let pos = buf.len() - 6;
    buf[pos..pos + 4].copy_from_slice(&address(server).ip().octets());
    buf[pos + 4..].copy_from_slice(&address(server).port().to_le_bytes());
    buf
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn one_request_and_one_explicit_offer_transfer_a_verified_file_between_two_engines() {
    transfer(false).await;
}

#[tokio::test]
async fn extended_invitation_supplies_the_hash_and_mandatory_peer_obfuscation() {
    transfer(true).await;
}

async fn transfer(required: bool) {
    let (a, b) = (Fixture::new().await, Fixture::new().await);
    let data = b"two directions one callback";
    let (get, share) = (a.small(data).await, seed(&b, data).await);
    let (server, l) = (listen().await, listen().await);
    let mut high = listening(&l);
    if required {
        high.crypt = download_kernel::ed2k::PeerCrypt::Required;
        high.user_hash = crate::ident::enable(&a).await;
        high.expected_user = Some(crate::ident::enable(&b).await);
        a.h.bandwidth()
            .set_limit(Scope::Direction(Down), download_kernel::Limit::Blocked);
    }
    let low = Config {
        user_hash: high.expected_user.unwrap(),
        expected_user: None,
        ..config()
    };
    let mut limits = common::limits();
    limits.connections = 2;
    limits.inbound = 1;
    limits.callback_reserve = 1;
    a.h.network().configure(limits, Policy::default()).unwrap();
    let (c, mut s) = login_as(&a, &server, high, HIGH).await;
    let (other, mut t) = login_as(&b, &server, low, LOW).await;
    let uploader = other.track(&share, local()).await.unwrap();
    assert_eq!(read(&mut t).await.1, 0x15);
    let (downloader, peers) = discover(&c, &get, &mut s, data, &[(LOW.to_le_bytes(), 4662)]).await;
    let send = async {
        let offer = uploader.wait_callback(deadline()).await.unwrap();
        assert_eq!(offer.address(), address(&l));
        assert_eq!(offer.user(), Some(high.user_hash));
        assert_eq!(b.h.network().usage().dialing, 0);
        offer.serve(low, deadline()).await
    };
    let forward = async {
        assert_eq!(read(&mut s).await, (BASE, 0x1c, LOW.to_le_bytes().to_vec()));
        let u = a.h.network().usage();
        assert_eq!((u.connected, u.dialing, u.streams, u.inbound), (1, 1, 1, 0));
        assert_eq!(a.h.active().await.unwrap().downloads, 0);
        // 无关联编号的旧失败不应中断本次请求。
        s.write_all(&packet(BASE, 0x36, &[])).await.unwrap();
        let mut offer = invitation(&l, Some(high.user_hash));
        if required {
            offer[12] = 7;
        }
        t.write_all(&offer).await.unwrap();
        if required {
            crate::ident::wait_verified(&get, &share).await;
            a.h.bandwidth()
                .set_limit(Scope::Direction(Down), download_kernel::Limit::Unlimited);
        }
    };
    let (up, down, ()) = tokio::join!(biased; send,downloader.callback(&peers[0],high,deadline(),accept_peer(&l)),forward);
    down.unwrap();
    up.unwrap();
    assert_eq!(a.bytes(), data);
    assert_eq!(
        b.h.snapshot(share.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    assert!(get.queue_positions().is_empty());
    let net = a.h.network();
    let stats = net.stats(net.sources(get.id())[0]).unwrap();
    assert_eq!(
        (stats.attempts, stats.successes, stats.last_success),
        (1, 1, Some(Path::ServerCallback))
    );
    assert_eq!(net.usage().inbound, 0);
    c.shutdown().await;
    other.shutdown().await;
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn both_low_ids_and_inactive_grants_never_send_a_request() {
    let f = Fixture::new().await;
    let task = f.small(b"a").await;
    let l = listen().await;
    let (client, mut s) = login_as(&f, &l, config(), 42).await;
    let (track, peers) = discover(&client, &task, &mut s, b"a", &[(LOW.to_le_bytes(), 4662)]).await;
    assert_eq!(
        track
            .callback(&peers[0], config(), deadline(), pending())
            .await,
        Err(Ed2kError::BothLowId)
    );
    assert!(matches!(
        track.wait_callback(deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    ));
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    assert_eq!(
        track
            .callback(&peers[0], config(), deadline(), pending())
            .await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    assert_eq!(f.h.network().usage().recent_dials, 1);
    assert!(f.h.network().sources(task.id()).is_empty());
    quiet(&mut s).await;
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn mismatched_callback_never_receives_hello_or_blocks_an_independent_direct_source() {
    let f = Fixture::new().await;
    let data = b"other route";
    let hash = digest(data);
    let task = f.small(data).await;
    let (server, l, other) = (listen().await, listen().await, listen().await);
    let cfg = listening(&l);
    let (client, mut s) = login_as(&f, &server, cfg, HIGH).await;
    let mut items: Vec<_> = (0..4).map(|i| ((LOW + i).to_le_bytes(), 4662)).collect();
    items.push((HIGH.to_le_bytes(), address(&other).port()));
    let (track, peers) = discover(&client, &task, &mut s, data, &items).await;
    for (i, peer) in peers[..4].iter().enumerate() {
        let id = LOW + i as u32;
        let corrupt = async {
            assert_eq!(read(&mut s).await, (BASE, 0x1c, id.to_le_bytes().to_vec()));
            let mut p = TcpStream::connect(address(&l)).await.unwrap();
            let mut buf = low_hello(&server, id);
            let pos = [23, 27, buf.len() - 1, 7][i];
            buf[pos] ^= 1;
            p.write_all(&buf).await.unwrap();
            eof(&mut p).await;
        };
        let (got, ()) = tokio::join!(
            track.callback(peer, cfg, deadline(), accept_peer(&l)),
            corrupt
        );
        assert_eq!(got, Err(Ed2kError::Handshake));
        let net = f.h.network();
        assert_eq!(net.usage().inbound, 0);
        let stats = net.stats(net.sources(task.id())[i]).unwrap();
        assert_eq!(
            stats.last_failure,
            Some((Path::ServerCallback, Failure::Credentials))
        );
    }
    let (got, ()) = tokio::join!(track.connect(&peers[4], cfg, deadline()), async {
        let mut p = timeout(common::TIME, accept_peer(&other))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read(&mut p).await.1, 1);
        p.write_all(&hello(true)).await.unwrap();
        identify(&mut p, hash).await;
        assert_eq!(read(&mut p).await.1, 0x54);
        p.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x47);
        p.write_all(&response(hash, 0, data)).await.unwrap();
        assert_eq!(read(&mut p).await.1, 0x56);
    });
    got.unwrap();
    assert_eq!(f.bytes(), data);
    client.shutdown().await;
    f.close().await;
}
