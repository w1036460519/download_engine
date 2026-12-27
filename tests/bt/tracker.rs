//! 本地临时端口模拟 Tracker，固定原始通告、时间和任务收尾顺序。无外部 DNS 或公网访问。
use super::*;
use crate::encoding::{bytes, dict, int};
use download_kernel::{
    Error, Protocol,
    bt::{
        Swarm,
        tracker::{Client, Event, Failure, Reachability, Report, Session, statuses},
    },
};
use std::sync::Arc;

#[path = "tracker/wire.rs"]
mod wire;

#[path = "../common/tracker.rs"]
mod endpoint_io;
pub(super) use endpoint_io::*;
pub(super) fn torrent(urls: &[String], private: bool) -> Torrent {
    metainfo_with_trackers(urls, private, single(b"data", 4))
}

#[test]
fn torrent_caps_distinct_valid_trackers_across_tiers() {
    let mut urls = vec!["http://example.org/one".to_string(); 513];
    urls.push("udp://without-port".to_string());
    urls.extend((1..=512).map(|i| format!("udp://example.org:{i}")));
    let parsed = torrent(&urls, true);
    assert!(parsed.is_private());
    assert_eq!(parsed.trackers().len(), 512);
    assert_eq!(parsed.trackers()[0][0].path(), "/one");
    assert_eq!(parsed.trackers()[511][0].port(), Some(511));
}

#[test]
fn torrent_diagnostics_do_not_reveal_private_tracker_credentials() {
    let t = torrent(
        &["https://tracker.test/private/secret?passkey=token".to_owned()],
        true,
    );
    assert!(
        t.trackers()
            .iter()
            .flatten()
            .any(|u| u.path().contains("secret"))
    );
    for log in [format!("{t:?}"), format!("{t:#?}")] {
        for sensitive in ["tracker.test", "secret", "passkey", "token"] {
            assert!(!log.contains(sensitive));
        }
    }
}
async fn setup(f: &Fixture, urls: &[String], private: bool) -> (Task, Session) {
    let t = torrent(urls, private)
        .add(&f.h, vec![f.selected("out", 4)], false)
        .await
        .unwrap();
    let session = Client::new(settings())
        .unwrap()
        .session(&t, Swarm::V1)
        .unwrap();
    (t, session)
}
pub(super) async fn announce(
    l: &TcpListener,
    session: &mut Session,
    body: &[u8],
) -> (Report, String) {
    let (result, text) = tokio::join!(session.next(Instant::now() + TIME), reply(l, body));
    (result.unwrap(), text)
}
async fn submit(f: &Fixture, cmd: Command) {
    timeout(TIME, f.h.submit(cmd).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}
async fn jump(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn empty_public_magnet_sites_respect_each_interval_and_do_not_spin() {
    let f = Fixture::new().await;
    let (a, b) = (server().await, server().await);
    let link = format!(
        "magnet:?xt=urn:btih:{}&tr=http://{}/a&tr=http://{}/b",
        "ab".repeat(20),
        a.local_addr().unwrap(),
        b.local_addr().unwrap()
    );
    let task = magnet::add(&f, &link, false).await;
    let session = Client::new(settings())
        .unwrap()
        .public_magnet(&task, Swarm::V1)
        .unwrap();
    check_independent_sites(&f, task.id(), session, a, b).await;
    f.close().await;
}

#[tokio::test]
async fn public_torrent_announce_list_refreshes_each_site_like_a_magnet() {
    let f = Fixture::new().await;
    let (a, b) = (server().await, server().await);
    let (task, session) = setup(&f, &[endpoint(&a), endpoint(&b)], false).await;
    check_independent_sites(&f, task.id(), session, a, b).await;
    f.close().await;
}

async fn check_independent_sites(
    f: &Fixture,
    id: download_kernel::TaskId,
    mut session: Session,
    a: TcpListener,
    b: TcpListener,
) {
    let long = dict(&[(b"interval", int(600)), (b"peers", bytes(&[]))]);
    let states = || {
        statuses(&f.h, id)
            .into_iter()
            .map(|s| s.state)
            .collect::<Vec<_>>()
    };
    assert_eq!(states(), [Reachability::Unchecked; 2]);
    let (first, _) = announce(&a, &mut session, &long).await;
    assert_eq!(states(), [Reachability::Empty, Reachability::Unchecked]);
    assert!(first.peers.is_empty());
    assert!(first.next.unwrap() <= Instant::now());
    // 未通过地址策略的对端也不算可用候选。
    let (second, _) = announce(&b, &mut session, &response(&[192, 0, 2, 1, 0, 80])).await;
    assert!(second.peers.is_empty());
    assert_eq!(states(), [Reachability::Empty, Reachability::Filtered]);
    assert!(second.next.unwrap() > Instant::now() + Duration::from_secs(55));
    assert!(matches!(
        session
            .next(Instant::now() + Duration::from_millis(20))
            .await,
        Err(Failure::Timeout)
    ));
    jump(65).await;
    let (next, head) = announce(
        &b,
        &mut session,
        &response(&compact(a.local_addr().unwrap())),
    )
    .await;
    assert_eq!(next.event, Event::Regular);
    assert!(!head.contains("event=started"));
    assert_eq!(next.peers.len(), 1);
    assert_eq!(states(), [Reachability::Empty, Reachability::Available]);
    let last = statuses(&f.h, id)[1];
    assert_eq!((last.index, last.swarm, last.peers), (2, Swarm::V1, 1));
    assert!(last.elapsed_ms.is_some());
    f.h.network().network_changed().unwrap();
    assert!(states().is_empty());
    announce(&a, &mut session, &long).await;
    assert_eq!(states(), [Reachability::Empty, Reachability::Unchecked]);
    drop(session);
    assert!(states().is_empty());
}

#[tokio::test]
async fn parallel_magnet_merges_sources_without_reannouncing_or_extending_grants() {
    use download_kernel::bt::discovery::{Session as Discovery, Source};
    let f = Fixture::new().await;
    let (a, b) = (server().await, server().await);
    let link = format!(
        "magnet:?xt=urn:btih:{}&tr=http://{}/a&tr=http://{}/b",
        "cd".repeat(20),
        a.local_addr().unwrap(),
        b.local_addr().unwrap()
    );
    let task = magnet::add(&f, &link, false).await;
    let mut discovery = Discovery::public_magnet(&task, OUR);
    discovery
        .enable_tracker(&Client::new(settings()).unwrap(), Swarm::V1)
        .unwrap();
    let source = Source::Tracker(Swarm::V1);
    let first = dict(&[
        (b"interval", int(300)),
        (b"peers", bytes(&compact(a.local_addr().unwrap()))),
    ]);
    let (r, _) = tokio::join!(
        discovery.next(source, Instant::now() + TIME),
        reply(&a, &first)
    );
    r.unwrap();
    // 第二站已并发请求，不需要等待第一个站点的补源定时器。
    assert!(statuses(&f.h, task.id())[1].in_flight);
    let second = response(&compact(b.local_addr().unwrap()));
    let (r, head) = tokio::join!(
        discovery.next(source, Instant::now() + TIME),
        reply(&b, &second)
    );
    r.unwrap();
    assert!(head.contains("event=started"));
    assert_eq!(discovery.peers().await.unwrap().len(), 2);
    jump(65).await;
    let peers = discovery.peers().await.unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].address(), a.local_addr().unwrap());
    jump(240).await;
    assert!(discovery.peers().await.unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn failed_tracker_records_backoff_then_recovers_without_logging_secrets() {
    let f = Fixture::new().await;
    let l = server().await;
    let (task, mut session) = setup(&f, &[endpoint(&l)], false).await;
    let attempt = session.next(Instant::now() + TIME);
    let (result, _) = tokio::join!(attempt, reply(&l, b"d14:failure reason6:secrete"));
    assert!(matches!(result, Err(Failure::Rejected)));
    let report = statuses(&f.h, task.id());
    assert_eq!(report[0].state, Reachability::Rejected);
    let data = serde_json::to_string(&report).unwrap();
    // 检查实际的站点路径，避免与公开的 last_announce_at 时间字段混淆。
    for secret in ["pass", "secret", "127.0.0.1", "/announce"] {
        assert!(!data.contains(secret));
    }
    assert_eq!(report[0].consecutive_failures, 1);
    // 旧版首次失败只等 15 秒。新策略到 30 秒之前没有新的请求。
    jump(16).await;
    assert!(matches!(
        session
            .next(Instant::now() + Duration::from_millis(20))
            .await,
        Err(Failure::Timeout)
    ));
    assert_eq!(statuses(&f.h, task.id()), report);
    jump(15).await;
    announce(&l, &mut session, &response(&[])).await;
    let recovered = statuses(&f.h, task.id())[0];
    assert_eq!(recovered.state, Reachability::Empty);
    assert_eq!(recovered.consecutive_failures, 0);
    f.close().await;
}

#[tokio::test]
async fn private_source_downloads_then_announces_complete_and_stop_once() {
    let f = Fixture::new().await;
    let tracker = server().await;
    let peer = server().await;
    let address = peer.local_addr().unwrap();
    let (task, mut session) = setup(&f, &[endpoint(&tracker)], true).await;
    assert_eq!(
        task.connect(address, config(), Instant::now() + TIME).await,
        Err(BtError::Unsupported)
    );
    assert!(matches!(
        Client::new(settings()).unwrap().session(&task, Swarm::V1),
        Err(Failure::Busy)
    ));
    let mut list = compact(address);
    list.extend(compact(address));
    list.extend([192, 0, 2, 1, 0, 80]);
    let (mut report, first) = announce(&tracker, &mut session, &response(&list)).await;
    assert_eq!(report.event, Event::Started);
    assert_eq!(report.peers.len(), 1);
    assert!(first.starts_with("GET /announce?pass=one%2Btwo&info_hash="));
    assert!(first.contains("&left=4&") && first.contains("&event=started "));
    let p = report.peers.pop().unwrap();
    assert_eq!(p.address(), address);
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    assert_eq!(f.h.network().usage().discoveries, 0);
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 0);
    let (done, ()) = tokio::join!(p.connect(config(), Instant::now() + TIME), async {
        let (mut s, _) = timeout(TIME, peer.accept()).await.unwrap().unwrap();
        let mut hello = [0; 68];
        s.read_exact(&mut hello).await.unwrap();
        assert_eq!(&hello[..], extended(task.torrent().info_hash(), OUR));
        s.write_all(&handshake(task.torrent().info_hash(), THEIR))
            .await
            .unwrap();
        start(&mut s, 0x80, 0).await;
        assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
        send(&mut s, &piece(0, 0, b"data")).await;
        assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
        assert_eq!(read(&mut s).await, [3]);
    });
    done.unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"data");
    let (report, second) = announce(&tracker, &mut session, &response(&[])).await;
    assert_eq!(report.event, Event::Completed);
    assert!(second.contains("&downloaded=4&left=0&"), "{second}");
    assert!(second.contains("&event=completed&trackerid=A%2B%26"));
    assert_eq!(
        session
            .next(Instant::now() + Duration::from_millis(25))
            .await
            .err(),
        Some(Failure::Timeout)
    );
    let body = response(&[]);
    let (done, stop) = tokio::join!(session.stop(Instant::now() + TIME), reply(&tracker, &body));
    done.unwrap();
    assert!(stop.contains("&event=stopped") && stop.contains("&numwant=0&"));
    assert_eq!(
        p.connect(config(), Instant::now() + TIME).await,
        Err(BtError::Cancelled)
    );
    assert_eq!(
        session.next(Instant::now() + TIME).await.err(),
        Some(Failure::Closed)
    );
    f.close().await;
}

#[tokio::test]
async fn paused_overdue_announce_resumes_once_without_overriding_manual_pause() {
    let f = Fixture::new().await;
    let l = server().await;
    let (t, mut session) = setup(&f, &[endpoint(&l)], false).await;
    let (report, _) = announce(&l, &mut session, &response(&[])).await;
    assert!(report.next.unwrap() > Instant::now() + Duration::from_secs(55));
    submit(&f, Command::Pause(Target::Task(t.id()))).await;
    submit(&f, Command::Pause(Target::All)).await;
    jump(121).await;
    submit(&f, Command::Resume(Target::All)).await;
    let next = session.next(Instant::now() + TIME);
    tokio::pin!(next);
    assert!(timeout(Duration::from_millis(30), &mut next).await.is_err());
    assert_eq!(f.h.network().usage().recent_dials, 0);
    submit(&f, Command::Resume(Target::Task(t.id()))).await;
    f.h.management().prepare_task(t.id()).await.unwrap();
    let body = response(&[]);
    let (result, request) = tokio::join!(next, reply(&l, &body));
    assert_eq!(result.unwrap().event, Event::Regular);
    assert!(!request.contains("&event="));
    assert!(request.contains("trackerid=A%2B%26"));
    assert_eq!(f.h.network().usage().recent_dials, 1);
    f.close().await;
}

#[tokio::test]
async fn cancellation_during_response_drains_before_pause_or_deletion_finishes() {
    let f = Fixture::new().await;
    let l = server().await;
    let (t, mut session) = setup(&f, &[endpoint(&l)], false).await;
    let work = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    for pause in [true, false] {
        let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        assert!(head(&mut s).await.contains("&event=started"));
        assert_eq!(f.h.network().usage().discoveries, 1);
        let gate = Target::Protocol(Protocol::Bt);
        submit(
            &f,
            if pause {
                Command::Pause(gate)
            } else {
                Command::Remove(t.id())
            },
        )
        .await;
        assert_eq!(f.h.network().usage().discoveries, 0);
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
        if pause {
            submit(&f, Command::Resume(gate)).await;
            f.h.management().prepare_task(t.id()).await.unwrap();
        }
    }
    assert!(matches!(
        work.await.unwrap(),
        Err(Failure::Kernel(Error::Missing | Error::Deleting))
    ));
    f.close().await;
}

#[tokio::test]
async fn private_failover_invalidates_old_peer_closes_socket_and_isolates_tracker_id() {
    let f = Fixture::new().await;
    let a = server().await;
    let b = server().await;
    let peer = server().await;
    let (t, mut session) = setup(&f, &[endpoint(&a), endpoint(&b)], true).await;
    let bytes = response(&compact(peer.local_addr().unwrap()));
    let (mut first, _) = announce(&a, &mut session, &bytes).await;
    let old = first.peers.pop().unwrap();
    let worker = old.clone();
    let mut cfg = config();
    cfg.idle_timeout = Duration::from_secs(600);
    let job = tokio::spawn(async move {
        worker
            .connect(cfg, Instant::now() + Duration::from_secs(600))
            .await
    });
    let (mut socket, _) = timeout(TIME, peer.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    socket.read_exact(&mut hello).await.unwrap();
    socket
        .write_all(&handshake(t.torrent().info_hash(), THEIR))
        .await
        .unwrap();
    assert_eq!(read(&mut socket).await, [5, 0]);
    assert_eq!(f.h.network().usage().connected, 1);
    jump(61).await;
    let (result, first, backup) = tokio::join!(
        session.next(Instant::now() + TIME),
        reply(&a, b"d14:failure reason6:failede"),
        reply(&b, &bytes)
    );
    assert_eq!(result.unwrap().event, Event::Started);
    assert!(first.contains("trackerid=A%2B%26"));
    assert!(!backup.contains("trackerid="));
    assert!(backup.contains("event=started"));
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(
        old.connect(config(), Instant::now() + TIME).await,
        Err(BtError::Cancelled)
    );
    assert_eq!(f.h.network().usage().connected, 0);
    jump(61).await;
    let (later, _) = announce(&b, &mut session, &bytes).await;
    assert_eq!(later.event, Event::Regular);
    assert!(
        timeout(Duration::from_millis(25), a.accept())
            .await
            .is_err()
    );
    f.close().await;
}

#[tokio::test]
async fn proxy_and_denied_ip_prevent_tracker_requests_before_socket_creation() {
    use download_kernel::network::{NetworkError, Policy, Proxy};
    let f = Fixture::new().await;
    let l = server().await;
    let (t, mut session) = setup(&f, &[endpoint(&l)], false).await;
    f.h.network()
        .configure(
            common::limits(),
            Policy {
                proxy: Some(Proxy {
                    address: l.local_addr().unwrap(),
                    profile: 1,
                }),
                ..Policy::default()
            },
        )
        .unwrap();
    assert_eq!(
        session.next(Instant::now() + TIME).await.err(),
        Some(Failure::Network(NetworkError::Policy))
    );
    drop(session);
    f.h.network()
        .configure(common::limits(), Policy::default())
        .unwrap();
    let mut cfg = settings();
    cfg.tracker = Arc::new(|_, address| address.is_none());
    let mut session = Client::new(cfg).unwrap().session(&t, Swarm::V1).unwrap();
    assert_eq!(
        session.next(Instant::now() + TIME).await.err(),
        Some(Failure::Untrusted)
    );
    assert_eq!(statuses(&f.h, t.id())[0].last_announce_at, None);
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    f.close().await;
}

#[tokio::test]
async fn hybrid_announces_each_hash_independently_but_private_has_one_active_tracker() {
    use crate::encoding::{LEAF, digest, file};
    for private in [false, true] {
        let f = Fixture::new().await;
        let l = server().await;
        let info = dict(&[
            (
                b"file tree",
                dict(&[(b"x", file(4, Some(digest(b"data"))))]),
            ),
            (b"length", int(4)),
            (b"meta version", int(2)),
            (b"name", bytes(b"x")),
            (b"piece length", int(LEAF)),
            (b"pieces", bytes(&Sha1::digest(b"data"))),
            (b"private", int(usize::from(private))),
        ]);
        let wrapped = dict(&[
            (b"announce", bytes(endpoint(&l).as_bytes())),
            (b"info", info.clone()),
            (b"piece layers", dict(&[])),
        ]);
        let task = Torrent::parse(&wrapped)
            .unwrap()
            .add(&f.h, vec![f.selected("out", 4)], false)
            .await
            .unwrap();
        let c = Client::new(settings()).unwrap();
        let mut legacy = c.session(&task, Swarm::V1).unwrap();
        let modern = c.session(&task, Swarm::V2);
        if private {
            assert!(matches!(modern, Err(Failure::Busy)));
        } else {
            let mut modern = modern.unwrap();
            for (session, hash, interval) in [
                (&mut legacy, Sha1::digest(&info).to_vec(), 120),
                (&mut modern, digest(&info)[..20].to_vec(), 600),
            ] {
                let body = dict(&[(b"interval", int(interval)), (b"peers", bytes(&[]))]);
                let (report, request) = announce(&l, session, &body).await;
                assert_eq!(report.event, Event::Started);
                let raw = request
                    .split("info_hash=")
                    .nth(1)
                    .unwrap()
                    .split('&')
                    .next()
                    .unwrap();
                assert_eq!(
                    percent_encoding::percent_decode_str(raw).collect::<Vec<_>>(),
                    hash
                );
            }
            // 两次响应来自同一个 URL，第二个 InfoHash 的期限不能覆盖第一个。
            let rows = statuses(&f.h, task.id());
            assert_eq!(rows.len(), 2);
            assert_eq!((rows[0].swarm, rows[0].interval), (Swarm::V1, Some(120)));
            assert_eq!((rows[1].swarm, rows[1].interval), (Swarm::V2, Some(600)));
            assert!(rows[0].next_at_ms.unwrap() < rows[1].next_at_ms.unwrap());
        }
        f.close().await;
    }
}

#[tokio::test]
async fn one_dial_per_second_still_reaches_the_next_tier_after_failure() {
    let f = Fixture::new().await;
    let mut limits = common::limits();
    limits.dials_per_second = 1;
    f.h.network().configure(limits, Default::default()).unwrap();
    let a = server().await;
    let b = server().await;
    let (_, mut session) = setup(&f, &[endpoint(&a), endpoint(&b)], false).await;
    let body = response(&[]);
    let (result, _, request) = tokio::join!(
        session.next(Instant::now() + TIME),
        reply(&a, b"d14:failure reason6:failede"),
        reply(&b, &body)
    );
    assert_eq!(result.unwrap().event, Event::Started);
    assert!(request.contains("&event=started"));
    assert!(
        timeout(Duration::from_millis(20), a.accept())
            .await
            .is_err()
    );
    f.close().await;
}

#[tokio::test]
async fn private_flag_on_generic_source_does_not_grant_tracker_authority() {
    use download_kernel::network::{Endpoint, NetworkError, Path, Route, SourceSpec};
    let f = Fixture::new().await;
    let l = server().await;
    let (t, _session) = setup(&f, &[endpoint(&l)], true).await;
    for private in [false, true] {
        let spec = SourceSpec {
            epoch: f.h.network().epoch(),
            scope: 0,
            private,
            endpoint: Endpoint::Bt {
                swarm: [3; 32],
                verified: None,
            },
            routes: vec![Route {
                path: Path::Tcp,
                address: l.local_addr().unwrap(),
            }],
            expires: Instant::now() + TIME,
            invitation: None,
        };
        assert_eq!(
            f.h.register_source(t.id(), spec).await.err(),
            Some(NetworkError::Policy)
        );
    }
    assert!(f.h.network().sources(t.id()).is_empty());
    f.close().await;
}

#[tokio::test]
async fn queued_tracker_rounds_share_dial_budget_and_leave_body_slots_free() {
    let f = Fixture::new().await;
    let mut limits = common::limits();
    limits.dialing = 2;
    f.h.network().configure(limits, Default::default()).unwrap();
    let l = server().await;
    let url = endpoint(&l);
    let mut jobs = Vec::new();
    for i in 0..5 {
        let t = torrent(std::slice::from_ref(&url), false)
            .add(&f.h, vec![f.selected(&format!("out{i}"), 4)], false)
            .await
            .unwrap();
        let mut session = Client::new(settings())
            .unwrap()
            .session(&t, Swarm::V1)
            .unwrap();
        jobs.push(tokio::spawn(async move {
            session.next(Instant::now() + TIME).await.map(|r| r.event)
        }));
    }
    let receive = || async {
        let (mut s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        assert!(head(&mut s).await.contains("&event=started"));
        s
    };
    let mut a = receive().await;
    let mut b = receive().await;
    assert!(
        timeout(Duration::from_millis(40), l.accept())
            .await
            .is_err()
    );
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    assert_eq!(f.h.network().usage().discoveries, 2);
    let body = response(&[]);
    write_reply(&mut a, &body).await;
    write_reply(&mut b, &body).await;
    for _ in 0..3 {
        let mut socket = receive().await;
        write_reply(&mut socket, &body).await;
    }
    for job in jobs {
        assert_eq!(job.await.unwrap().unwrap(), Event::Started);
    }
    f.close().await;
}

#[tokio::test]
async fn partial_selection_and_padding_never_report_full_seed_or_send_completed() {
    let f = Fixture::new().await;
    let l = server().await;
    let mut pieces = Vec::new();
    pieces.extend(Sha1::digest(b"abc\0"));
    pieces.extend(Sha1::digest(b"skip"));
    let info = dict(&[
        (
            b"files",
            b"ld6:lengthi3e4:pathl1:aee d4:attr1:p6:lengthi1ee d6:lengthi4e4:pathl1:beee"
                .iter()
                .copied()
                .filter(|&x| x != b' ')
                .collect(),
        ),
        (b"name", bytes(b"folder")),
        (b"piece length", int(4)),
        (b"pieces", bytes(&pieces)),
    ]);
    let wrapped = dict(&[
        (b"announce", bytes(endpoint(&l).as_bytes())),
        (b"info", info),
    ]);
    let t = Torrent::parse(&wrapped)
        .unwrap()
        .add(
            &f.h,
            vec![f.selected("out", 3), Entry::Padding(1), Entry::Skip(4)],
            false,
        )
        .await
        .unwrap();
    let mut session = Client::new(settings())
        .unwrap()
        .session(&t, Swarm::V1)
        .unwrap();
    let (_, first) = announce(&l, &mut session, &response(&[])).await;
    assert!(first.contains("&left=7&"));
    let (mut socket, job) = outbound(&t).await;
    start(&mut socket, 0xc0, 0).await;
    assert_eq!(read(&mut socket).await, request(6, 0, 0, 3));
    send(&mut socket, &piece(0, 0, b"abc")).await;
    assert_eq!(read(&mut socket).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut socket).await, [3]);
    drop(socket);
    job.await.unwrap().unwrap();
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    jump(61).await;
    let (report, request) = announce(&l, &mut session, &response(&[])).await;
    assert_eq!(report.event, Event::Regular);
    assert!(request.contains("&downloaded=3&left=4&"));
    f.close().await;
}

#[tokio::test]
async fn public_tracker_window_keeps_sliding_after_finding_peers() {
    let f = Fixture::new().await;
    let mut limits = common::limits();
    limits.connections = 32;
    limits.per_task = 24;
    limits.per_ip = 24;
    limits.per_origin = 24;
    limits.dialing = 20;
    f.h.network().configure(limits, Default::default()).unwrap();
    let listener = server().await;
    let mut link = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
    for i in 0..36 {
        link.push_str(&format!(
            "&tr=http://{}/{i}",
            listener.local_addr().unwrap()
        ));
    }
    let task = magnet::add(&f, &link, false).await;
    let mut session = Client::new(settings())
        .unwrap()
        .public_magnet(&task, Swarm::V1)
        .unwrap();
    let mut requests = vec![];
    let mut sent = 0usize;
    let mut received = 0usize;
    for batch in 0..36 {
        let body = response(&[127, 0, 0, 1, 32, batch as u8]);
        let size =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).len() + body.len();
        let (result, ()) = tokio::join!(session.next(Instant::now() + TIME), async {
            let target = (36 - batch).min(20);
            while requests.len() < target {
                let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
                sent += head(&mut socket).await.len();
                requests.push(socket);
            }
            if batch < 3 {
                assert_eq!(f.h.network().usage().discoveries, 20);
                assert!(
                    timeout(Duration::from_millis(20), listener.accept())
                        .await
                        .is_err()
                );
            }
            write_reply(&mut requests.pop().unwrap(), &body).await;
            received += size;
        });
        assert_eq!(result.unwrap().event, Event::Started);
    }
    let sites = statuses(&f.h, task.id());
    assert_eq!(sites.len(), 36);
    assert!(
        sites
            .iter()
            .all(|s| s.successes == 1 && s.peers_accepted == 1 && !s.in_flight)
    );
    assert_eq!(
        sites.iter().map(|s| s.traffic.sent).sum::<u128>(),
        sent as u128
    );
    assert_eq!(
        sites.iter().map(|s| s.traffic.received).sum::<u128>(),
        received as u128
    );
    assert_eq!(f.h.network().usage().discoveries, 0);
    f.close().await;
}
