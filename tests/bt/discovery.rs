//! 联合发现保留真实的来源生命周期。测试只用回环 Tracker、DHT 节点和 PEX 对端。
use super::*;
use download_kernel::{
    Error, Protocol,
    bt::{
        Peer, Swarm, dht as kd,
        discovery::{Failure, Report, Session, Source},
        tracker::{Client, Event},
    },
};
use std::net::SocketAddr;

#[path = "discovery/metadata.rs"]
mod metadata;

const TRACKER: Source = Source::Tracker(Swarm::V1);
const DHT: Source = Source::Dht(Swarm::V1);

async fn create(f: &Fixture, l: &TcpListener, private: bool) -> (Task, Session) {
    let t = tracker::torrent(&[tracker::endpoint(l)], private)
        .add(&f.h, vec![f.selected("out", 4)], false)
        .await
        .unwrap();
    let s = Session::new(&t, OUR);
    (t, s)
}
fn client() -> Client {
    Client::new(tracker::settings()).unwrap()
}
async fn publish(s: &mut Session, l: &TcpListener, swarm: Swarm, address: SocketAddr) -> String {
    let body = tracker::response(&tracker::compact(address));
    let (r, text) = tokio::join!(
        s.next(Source::Tracker(swarm), Instant::now() + TIME),
        tracker::reply(l, &body)
    );
    assert!(
        matches!(
            r,
            Ok(Report::Tracker {
                event: Event::Started,
                next: Some(_)
            })
        ),
        "{r:?}"
    );
    text
}
async fn single_peer(s: &Session) -> Peer {
    let mut list = s.peers().await.unwrap();
    assert_eq!(list.len(), 1);
    list.pop().unwrap()
}
async fn start_dial(p: Peer, listener: &TcpListener, hash: [u8; 20]) -> (TcpStream, Job) {
    let job = tokio::spawn(async move { p.connect(config(), Instant::now() + TIME).await });
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    timeout(TIME, socket.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hello.as_slice(), extended(hash, OUR));
    (socket, job)
}
async fn finish_dial(socket: &mut TcpStream, hash: [u8; 20]) {
    socket.write_all(&handshake(hash, THEIR)).await.unwrap();
    assert_eq!(read(socket).await, [5, 0]);
}
async fn command(f: &Fixture, cmd: Command) {
    timeout(TIME, f.h.submit(cmd).await.unwrap().wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn tracker_and_pex_share_one_dial_and_only_the_last_source_can_close_it() {
    for first in [Source::Pex, TRACKER] {
        let f = Fixture::new().await;
        let site = tracker::server().await;
        let target = tracker::server().await;
        let address = target.local_addr().unwrap();
        let (task, mut s) = create(&f, &site, false).await;
        let hash = task.torrent().info_hash();
        assert!(s.enabled().is_empty());
        assert_eq!(
            s.next(TRACKER, Instant::now() + TIME).await,
            Err(Failure::Disabled)
        );
        s.enable_tracker(&client(), Swarm::V1).unwrap();
        s.enable_pex(pex::settings()).await.unwrap();
        publish(&mut s, &site, Swarm::V1, address).await;
        let (introducer, reporter) = pex::introduce(&task, address).await;
        assert_eq!(
            s.next(Source::Pex, Instant::now() + TIME).await.unwrap(),
            Report::Pex
        );
        let candidate = single_peer(&s).await;
        assert_eq!(candidate.sources(), [TRACKER, Source::Pex]);
        let second = single_peer(&s).await;
        let (mut socket, job) = start_dial(candidate, &target, hash).await;
        assert!(s.peers().await.unwrap().is_empty());
        let before = f.h.network().usage().recent_dials;
        assert_eq!(
            second.connect(config(), Instant::now() + TIME).await,
            Err(BtError::Kernel(Error::Busy))
        );
        assert_eq!(f.h.network().usage().recent_dials, before);
        assert!(s.disable(first));
        assert!(!s.disable(first));
        let last = if first == TRACKER {
            Source::Pex
        } else {
            TRACKER
        };
        assert_eq!(second.sources(), [last]);
        finish_dial(&mut socket, hash).await;
        drop(introducer);
        reporter.await.unwrap().unwrap();
        assert!(!job.is_finished());
        assert_eq!(f.h.network().connections(task.id()).len(), 1);
        assert!(s.disable(last));
        assert_eq!(
            timeout(TIME, job).await.unwrap().unwrap(),
            Err(BtError::Cancelled)
        );
        assert!(second.sources().is_empty());
        assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
        assert!(s.peers().await.unwrap().is_empty());
        f.close().await;
    }
}

#[tokio::test]
async fn pex_withdrawn_before_handshake_never_keeps_a_tracker_connection_alive() {
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let address = target.local_addr().unwrap();
    let (task, mut s) = create(&f, &site, false).await;
    s.enable_tracker(&client(), Swarm::V1).unwrap();
    s.enable_pex(pex::settings()).await.unwrap();
    publish(&mut s, &site, Swarm::V1, address).await;
    let (introducer, reporter) = pex::introduce(&task, address).await;
    let p = single_peer(&s).await;
    let (mut socket, job) = start_dial(p.clone(), &target, task.torrent().info_hash()).await;
    drop(introducer);
    reporter.await.unwrap().unwrap();
    assert_eq!(p.sources(), [TRACKER]);
    finish_dial(&mut socket, task.torrent().info_hash()).await;
    s.disable(TRACKER);
    assert_eq!(
        timeout(TIME, job).await.unwrap().unwrap(),
        Err(BtError::Cancelled)
    );
    assert_eq!(s.enabled(), [Source::Pex]);
    f.close().await;
}

#[tokio::test]
async fn private_task_accepts_only_its_tracker_and_reopening_never_revives_old_grants() {
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let addr = target.local_addr().unwrap();
    let (_task, mut s) = create(&f, &site, true).await;
    let node = dht::node(&f, vec![], 6200).await;
    assert_eq!(
        s.enable_dht(&node, Swarm::V1),
        Err(Failure::Dht(kd::Failure::Private))
    );
    assert_eq!(s.enable_pex(pex::settings()).await, Err(BtError::Private));
    assert_eq!(
        s.next(DHT, Instant::now() + TIME).await,
        Err(Failure::Disabled)
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    s.enable_tracker(&client(), Swarm::V1).unwrap();
    publish(&mut s, &site, Swarm::V1, addr).await;
    let old = single_peer(&s).await;
    let body = tracker::response(&[]);
    let (done, stop) = tokio::join!(
        s.stop_tracker(Swarm::V1, Instant::now() + TIME),
        tracker::reply(&site, &body)
    );
    done.unwrap();
    assert!(stop.contains("event=stopped"));
    assert!(s.enabled().is_empty());
    s.enable_tracker(&client(), Swarm::V1).unwrap();
    publish(&mut s, &site, Swarm::V1, addr).await;
    assert_eq!(
        old.connect(config(), Instant::now() + TIME).await,
        Err(BtError::Cancelled)
    );
    assert_eq!(single_peer(&s).await.sources(), [TRACKER]);
    assert!(
        timeout(Duration::from_millis(40), target.accept())
            .await
            .is_err()
    );
    node.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn pause_drains_the_active_slot_resume_keeps_only_live_candidates_and_rotation_invalidates_them()
 {
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let addr = target.local_addr().unwrap();
    let (task, mut s) = create(&f, &site, false).await;
    s.enable_tracker(&client(), Swarm::V1).unwrap();
    s.enable_pex(pex::settings()).await.unwrap();
    publish(&mut s, &site, Swarm::V1, addr).await;
    let (_intro, reporter) = pex::introduce(&task, addr).await;
    let candidate = single_peer(&s).await;
    let hash = task.torrent().info_hash();
    let (mut socket, job) = start_dial(candidate.clone(), &target, hash).await;
    finish_dial(&mut socket, hash).await;
    let task_target = Target::Task(task.id());
    command(&f, Command::Pause(task_target)).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert_eq!(reporter.await.unwrap(), Err(BtError::Cancelled));
    command(&f, Command::Pause(Target::Protocol(Protocol::Bt))).await;
    command(&f, Command::Resume(Target::Protocol(Protocol::Bt))).await;
    assert!(s.peers().await.unwrap().is_empty());
    assert_eq!(f.h.network().usage().connected, 0);
    command(&f, Command::Resume(task_target)).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    let live = single_peer(&s).await;
    assert_eq!(live.sources(), [TRACKER]);
    let (mut socket, job) = start_dial(live, &target, hash).await;
    finish_dial(&mut socket, hash).await;
    f.h.network().network_changed().unwrap();
    assert_eq!(job.await.unwrap(), Err(BtError::Cancelled));
    assert!(candidate.sources().is_empty());
    assert!(s.peers().await.unwrap().is_empty());
    let fresh = publish(&mut s, &site, Swarm::V1, addr).await;
    assert!(!fresh.contains("trackerid="));
    assert_eq!(single_peer(&s).await.sources(), [TRACKER]);
    f.close().await;
}

#[tokio::test]
async fn p2p_switch_retires_grants_without_rotating_the_http_network() {
    use download_kernel::network::Policy;
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let addr = target.local_addr().unwrap();
    let (_task, mut s) = create(&f, &site, false).await;
    s.enable_tracker(&client(), Swarm::V1).unwrap();
    s.enable_pex(pex::settings()).await.unwrap();
    publish(&mut s, &site, Swarm::V1, addr).await;
    let stale = single_peer(&s).await;
    let net = f.h.network();
    let epoch = net.epoch();
    net.configure(
        common::limits(),
        Policy {
            p2p: false,
            ..Default::default()
        },
    )
    .unwrap();
    net.configure(common::limits(), Policy::default()).unwrap();
    assert_eq!(net.epoch(), epoch);
    assert!(stale.sources().is_empty());
    assert!(s.peers().await.unwrap().is_empty());
    assert_eq!(
        stale.connect(config(), Instant::now() + TIME).await,
        Err(BtError::Cancelled)
    );
    let request = publish(&mut s, &site, Swarm::V1, addr).await;
    assert!(!request.contains("trackerid="));
    assert_eq!(single_peer(&s).await.sources(), [TRACKER]);
    assert!(
        timeout(Duration::from_millis(30), target.accept())
            .await
            .is_err()
    );
    f.close().await;
}

#[tokio::test]
async fn full_candidate_list_keeps_independent_grants_and_applies_hot_address_policy() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let f = Fixture::new().await;
    let site = tracker::server().await;
    let target = tracker::server().await;
    let address = target.local_addr().unwrap();
    let (task, mut s) = create(&f, &site, false).await;
    let mut limits = common::limits();
    limits.sources = 1;
    limits.inbound = 1;
    f.h.network().configure(limits, Default::default()).unwrap();
    let flag = Arc::new(AtomicBool::new(true));
    let gate = flag.clone();
    let mut settings = tracker::settings();
    settings.peer = Arc::new(move |a| a.ip().is_loopback() && gate.load(Ordering::Acquire));
    let tracker = Client::new(settings).unwrap();
    s.enable_tracker(&tracker, Swarm::V1).unwrap();
    s.enable_pex(pex::settings()).await.unwrap();
    publish(&mut s, &site, Swarm::V1, address).await;
    let (intro, job) = pex::introduce(&task, address).await;
    let peer = single_peer(&s).await;
    assert_eq!(peer.sources(), [TRACKER, Source::Pex]);
    flag.store(false, Ordering::Release);
    assert_eq!(peer.sources(), [Source::Pex]);
    assert_eq!(single_peer(&s).await.sources(), [Source::Pex]);
    assert!(s.disable(Source::Pex));
    assert!(s.peers().await.unwrap().is_empty());
    assert_eq!(
        peer.connect(config(), Instant::now() + TIME).await,
        Err(BtError::Network(
            download_kernel::network::NetworkError::Policy
        ))
    );
    assert!(
        timeout(Duration::from_millis(20), target.accept())
            .await
            .is_err()
    );
    flag.store(true, Ordering::Release);
    assert_eq!(single_peer(&s).await.sources(), [TRACKER]);
    drop(intro);
    job.await.unwrap().unwrap();
    f.close().await;
}
