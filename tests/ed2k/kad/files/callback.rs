//! 从查源结果到真实回连的验收，UDP 信令和 TCP 对端分别控制。
use super::*;
#[path = "callback/buddy.rs"]
mod buddy;
#[path = "callback/runtime.rs"]
mod scheduling;
use crate::kad::probes::{checked, tcp, udp_request};
use download_kernel::{
    ed2k::kad::Tracking,
    network::{Failure, Path},
};
use packets::{hit, query, result, route};
use std::future::pending;

const BUDDY_ID: Hash = *b"four-word-buddy!";
const FILE: &[u8] = b"verified callback body";

async fn reader(f: &Fixture, seed: SocketAddrV4) -> (Node, TcpListener, Config, Task) {
    let l = TcpListener::bind(listen()).await.unwrap();
    let port = tcp(&l).port().try_into().unwrap();
    let node = Node::bind(
        &f.h,
        listen(),
        Settings {
            tcp_port: port,
            ..config_for(LOCAL, vec![seed])
        },
    )
    .await
    .unwrap();
    let cfg = Config {
        port,
        expected_user: None,
        ..config()
    };
    let dst = Link::parse(&url(FILE.len() as u64, digest(FILE)))
        .unwrap()
        .add(&f.h, f.dir.path().join("received"), false)
        .await
        .unwrap();
    (node, l, cfg, dst)
}
async fn incoming(l: &TcpListener) -> io::Result<TcpStream> {
    l.accept().await.map(|(s, _)| s)
}

fn direct(udp: &UdpSocket) -> Vec<u8> {
    let mut r = hit(USER, 4662, 6, 8, None);
    let pos = r.len() - 7;
    r[pos..pos + 2].copy_from_slice(&address(udp).port().to_le_bytes());
    r
}

fn buddy(udp: &UdpSocket, id: Hash) -> Vec<u8> {
    let mut r = hit(USER, 4662, 3, 0, None);
    r[16] += 3;
    r.extend([3, 1, 0, 0xfb, 127, 0, 0, 1, 8, 1, 0, 0xfa]);
    r.extend(address(udp).port().to_le_bytes());
    r.extend([2, 1, 0, 0xf8, 32, 0]);
    r.extend(hex::encode_upper(id).as_bytes());
    r
}

async fn discover(
    t: &Tracking,
    node: &Node,
    index: &UdpSocket,
    rows: &[Vec<u8>],
) -> download_kernel::ed2k::kad::SourceReport {
    let file = digest(FILE);
    let (report, ()) = tokio::join!(t.search(deadline()), async {
        route(index, node, file, 2).await;
        assert_eq!(recv(index, node).await, query(file, FILE.len() as u64));
        send(index, node, &result(file, rows)).await;
    });
    report.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn direct_udp_requires_proof_then_three_engines_publish_discover_and_transfer() {
    transfer(false).await;
}

#[tokio::test]
async fn direct_udp_forwards_required_crypt_and_the_original_requesters_hash() {
    transfer(true).await;
}

async fn transfer(required: bool) {
    let (index, a, b) = (
        Fixture::new().await,
        Fixture::new().await,
        Fixture::new().await,
    );
    let root = Node::bind(&index.h, listen(), config_for(SEED, vec![]))
        .await
        .unwrap();
    let svc = root.serve_sources(local()).unwrap();
    let (source, _, mut cfg) = publisher(&a, root.local_addr()).await;
    cfg.expected_user = None;
    let src = seed(&a, FILE).await;
    let upload = source.track(&src, USER, local()).await.unwrap();
    let mut listener = upload.listen_callbacks(deadline()).unwrap();
    assert!(matches!(
        upload.publish(deadline()).await,
        Err(Ed2kError::Capability)
    ));
    assert!(matches!(
        upload.listen_callbacks(deadline()),
        Err(Ed2kError::Kernel(Error::Busy))
    ));
    // 入站 UDP 证据必须来自本机从未发过 UDP 的地址。
    let witness = TcpListener::bind(listen()).await.unwrap();
    let s = UdpSocket::bind(listen()).await.unwrap();
    let (report, proof, ()) = tokio::join!(biased; upload.next(deadline()),
        source.check_udp(tcp(&witness), cfg, None, deadline()),
        async {
            let ticket = udp_request(&witness, &s, &source, 0).await;
            send(&s, &source, &checked(ticket, 0, source.local_addr().port())).await;
        }
    );
    proof.unwrap();
    assert_eq!(report.unwrap().responses, 1);
    assert_eq!(svc.sources(), 1);
    let (node, l, client, dst) = reader(&b, root.local_addr()).await;
    let download = node.track(&dst, client.user_hash, local()).await.unwrap();
    let found = download.search(deadline()).await.unwrap();
    assert!(found.peers.is_empty());
    assert_eq!(found.callbacks.len(), 1);
    let c = &found.callbacks[0];
    assert_eq!(
        (c.user_hash(), c.path(), c.target()),
        (USER, Path::UdpCallback, source.local_addr())
    );
    assert_eq!(
        download.callback(c, client, deadline(), pending()).await,
        Err(Ed2kError::Capability)
    );
    let proof_task = seed(&b, b"proof").await;
    observe(&proof_task, &l, client).await;
    let mut client = client;
    if required {
        client.crypt = download_kernel::ed2k::PeerCrypt::Required;
    }
    let (got, sent) = tokio::join!(
        download.callback(c, client, deadline(), incoming(&l)),
        async {
            let offer = listener.next(deadline()).await.unwrap();
            assert_eq!(
                (offer.address(), offer.user()),
                (tcp(&l), Some(client.user_hash))
            );
            assert_eq!(a.h.active().await.unwrap().uploads, 0);
            offer.serve(cfg, deadline()).await
        }
    );
    got.unwrap();
    sent.unwrap();
    assert_eq!(fs::read(b.dir.path().join("received")).unwrap(), FILE);
    assert_eq!(
        a.h.snapshot(src.id()).await.unwrap().task.uploaded,
        FILE.len() as u128
    );
    let net = b.h.network();
    assert_eq!(
        net.stats(net.sources(dst.id())[0]).unwrap().last_success,
        Some(Path::UdpCallback)
    );
    assert_eq!(net.usage().inbound, 0);
    source.shutdown().await;
    node.shutdown().await;
    root.shutdown().await;
    a.close().await;
    b.close().await;
    index.close().await;
}

#[tokio::test]
async fn failed_udp_can_use_same_users_buddy_without_ever_dialing_the_advertised_tcp_address() {
    let f = Fixture::new().await;
    let index = UdpSocket::bind(listen()).await.unwrap();
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let via = UdpSocket::bind(listen()).await.unwrap();
    let (node, l, cfg, task) = reader(&f, address(&index)).await;
    let proof = seed(&f, b"proof").await;
    observe(&proof, &l, cfg).await;
    let t = node.track(&task, cfg.user_hash, local()).await.unwrap();
    let r = discover(
        &t,
        &node,
        &index,
        &[
            hit(USER, 4662, 1, 0, None),
            hit(USER, 4662, 6, 0, None),
            hit(USER, 4662, 6, 12, None),
            hit(USER, 4662, 3, 0, None),
            buddy(&via, [0; 16]),
            direct(&udp),
            direct(&udp),
            buddy(&via, BUDDY_ID),
        ],
    )
    .await;
    assert_eq!((r.peers.len(), r.callbacks.len()), (1, 2));
    assert_eq!(task.candidates(cfg, None, Some((&t, &r))).unwrap().len(), 1);
    let (a, b) = (&r.callbacks[0], &r.callbacks[1]);
    assert_eq!((a.target(), b.target()), (address(&udp), address(&via)));
    let short = Config {
        idle_timeout: Duration::from_secs(2),
        ..cfg
    };
    let (failed, ()) = tokio::join!(t.callback(a, short, deadline(), pending()), async {
        let mut expected = vec![0xc5, 0x95];
        expected.extend(cfg.port.get().to_le_bytes());
        expected.extend(cfg.user_hash);
        expected.push(1);
        assert_eq!(recv(&udp, &node).await, expected);
        assert_eq!(
            t.callback(b, cfg, deadline(), pending()).await,
            Err(Ed2kError::Kernel(Error::Busy))
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
    });
    assert_eq!(failed, Err(Ed2kError::Timeout));
    assert!(matches!(
        t.callback(a, cfg, deadline(), pending()).await,
        Err(Ed2kError::Network(NetworkError::RetryAt(_)))
    ));
    let hash = digest(FILE);
    let (got, ()) = tokio::join!(t.callback(b, cfg, deadline(), incoming(&l)), async {
        let mut bytes = vec![0xe4, 0x52];
        bytes.extend(BUDDY_ID);
        bytes.extend(wire_id(hash));
        bytes.extend(cfg.port.get().to_le_bytes());
        assert_eq!(recv(&via, &node).await, bytes);
        let mut remote = TcpStream::connect(tcp(&l)).await.unwrap();
        remote
            .write_all(&hello_extended(false, 0, USER))
            .await
            .unwrap();
        assert_eq!(read(&mut remote).await.1, 0x4c);
        identify(&mut remote, hash).await;
        assert_eq!(read(&mut remote).await.1, 0x54);
        remote.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
        assert_eq!(read(&mut remote).await.1, 0x47);
        remote.write_all(&response(hash, 0, FILE)).await.unwrap();
        assert_eq!(read(&mut remote).await.1, 0x56);
    });
    got.unwrap();
    assert_eq!(fs::read(f.dir.path().join("received")).unwrap(), FILE);
    let net = f.h.network();
    let sources = net.sources(task.id());
    assert_eq!(
        net.stats(sources[0]).unwrap().last_failure,
        Some((Path::UdpCallback, Failure::Timeout))
    );
    assert_eq!(
        net.stats(sources[1]).unwrap().last_success,
        Some(Path::Buddy)
    );
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn wrong_user_gets_no_hello_and_old_candidates_cannot_survive_a_pause() {
    let f = Fixture::new().await;
    let index = UdpSocket::bind(listen()).await.unwrap();
    let target = UdpSocket::bind(listen()).await.unwrap();
    let (node, l, cfg, task) = reader(&f, address(&index)).await;
    let proof = seed(&f, b"proof").await;
    observe(&proof, &l, cfg).await;
    let t = node.track(&task, cfg.user_hash, local()).await.unwrap();
    let report = discover(
        &t,
        &node,
        &index,
        &[direct(&target), buddy(&target, BUDDY_ID)],
    )
    .await;
    let direct = &report.callbacks[0];
    let via = &report.callbacks[1];
    let (got, ()) = tokio::join!(t.callback(direct, cfg, deadline(), incoming(&l)), async {
        assert_eq!(&recv(&target, &node).await[..2], &[0xc5, 0x95]);
        let mut s = TcpStream::connect(tcp(&l)).await.unwrap();
        s.write_all(&hello_extended(false, 0, [3; 16]))
            .await
            .unwrap();
        assert_eq!(
            timeout(common::TIME, s.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    });
    assert_eq!(got, Err(Ed2kError::Handshake));
    let (got, ()) = tokio::join!(t.callback(via, cfg, deadline(), pending()), async {
        assert_eq!(&recv(&target, &node).await[..2], &[0xe4, 0x52]);
        command(&f, Command::Pause(Target::Task(task.id()))).await;
    });
    assert_eq!(got, Err(Ed2kError::Cancelled));
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    let net = f.h.network();
    let before = net.usage().recent_dials;
    assert_eq!(
        t.callback(via, cfg, deadline(), pending()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    assert_eq!(net.usage().recent_dials, before);
    assert_eq!(net.usage().inbound, 0);
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn truncated_and_replayed_datagrams_cannot_trigger_a_dial_or_revive_an_offer() {
    let f = Fixture::new().await;
    let task = seed(&f, FILE).await;
    let node = bind(&f, vec![]).await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let l = TcpListener::bind(listen()).await.unwrap();
    let t = node
        .track(&task, config().user_hash, local())
        .await
        .unwrap();
    let mut msg = vec![0xc5, 0x95];
    msg.extend(tcp(&l).port().to_le_bytes());
    msg.extend([2; 16]);
    msg.push(0);
    let mut service = t
        .listen_callbacks(Instant::now() + Duration::from_secs(300))
        .unwrap();
    let before = f.h.network().usage().recent_dials;
    send(&udp, &node, &msg[..10]).await;
    send(&udp, &node, &msg).await;
    let brief = || Instant::now() + Duration::from_millis(50);
    assert!(matches!(
        service.next(brief()).await,
        Err(Ed2kError::Timeout)
    ));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    send(&udp, &node, &msg).await;
    let offer = service.next(deadline()).await.unwrap();
    assert_eq!(offer.address(), tcp(&l));
    send(&udp, &node, &msg).await;
    assert!(matches!(
        service.next(brief()).await,
        Err(Ed2kError::Timeout)
    ));
    assert!(f.h.network().usage().recent_dials <= before);
    drop(service);
    let _replacement = t.listen_callbacks(deadline()).unwrap();
    assert_eq!(
        offer.serve(config(), deadline()).await,
        Err(Ed2kError::Network(NetworkError::Policy))
    );
    assert!(
        timeout(Duration::from_millis(30), l.accept())
            .await
            .is_err()
    );
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn removing_a_task_waiting_for_shared_tokens_never_sends_the_callback() {
    let f = Fixture::new().await;
    let index = UdpSocket::bind(listen()).await.unwrap();
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let (node, l, cfg, task) = reader(&f, address(&index)).await;
    let proof = seed(&f, b"proof").await;
    observe(&proof, &l, cfg).await;
    let t = node.track(&task, cfg.user_hash, local()).await.unwrap();
    let report = discover(&t, &node, &index, &[direct(&udp)]).await;
    let bw = f.h.bandwidth();
    tokio::time::sleep(Duration::from_millis(2)).await;
    bw.set_control(
        Upload,
        download_kernel::ControlBudget {
            bytes_per_second: 1.try_into().unwrap(),
            burst_bytes: 128.try_into().unwrap(),
            max_message: 128.try_into().unwrap(),
            messages_per_second: 10.try_into().unwrap(),
            burst_messages: 1.try_into().unwrap(),
            max_waiters: 1.try_into().unwrap(),
        },
    )
    .unwrap();
    bw.control_message(
        Upload,
        128,
        &tokio_util::sync::CancellationToken::new(),
        || Ok(()),
    )
    .await
    .unwrap();
    let before = bw.control_usage(Upload).bytes.transferred;
    let (got, ()) = tokio::join!(
        t.callback(&report.callbacks[0], cfg, deadline(), async {
            panic!("尚未发包")
        }),
        async {
            timeout(common::TIME, async {
                while bw.control_usage(Upload).waiting == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            command(&f, Command::Remove(task.id())).await;
        }
    );
    assert_eq!(got, Err(Ed2kError::Cancelled));
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    assert_eq!(bw.control_usage(Upload).bytes.transferred, before);
    assert!(
        timeout(Duration::from_millis(40), udp.recv_from(&mut [0; 64]))
            .await
            .is_err()
    );
    node.shutdown().await;
    f.close().await;
}
