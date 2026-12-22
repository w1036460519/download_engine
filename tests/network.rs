//! N1 只注入内存驱动。虚拟时钟和显式握手屏障保证无公网访问，也不依赖机器速度。
#[path = "network/admission.rs"]
mod admission;
#[path = "network/churn.rs"]
mod churn;
#[path = "network/limits.rs"]
mod limits;
#[path = "network/races.rs"]
mod races;
#[path = "network/routes.rs"]
mod routes;
#[path = "common/churn.rs"]
mod stress;
use download_kernel::{
    Direction::{Download, Upload},
    EngineHandle, Error, Limit,
    Protocol::{self, *},
    Scope, TaskId, TaskKey,
    controller::{Command, Config, Outcome, Slots, Target},
    network::*,
    transfer::{DiskId, WindowConfig},
};
use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    task::JoinHandle,
    time::{Instant, advance},
};

fn limits() -> Limits {
    Limits {
        connections: 12,
        per_task: 6,
        per_ip: 8,
        per_origin: 4,
        streams_per_connection: 8,
        task_streams: 10,
        sources: 8,
        routes: 6,
        dialing: 6,
        dials_per_second: 80,
        inbound: 5,
        callback_reserve: 1,
        negotiations: 2,
        probes: 2,
        tickets: 32,
        timeout: Duration::from_secs(30),
        attempt_timeout: Duration::from_secs(5),
        retry: Duration::from_secs(2),
    }
}
fn policy() -> Policy {
    Policy {
        assistance: true,
        ..Default::default()
    }
}
fn addr(n: u8) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, n], 4242))
}
fn until() -> Instant {
    Instant::now() + Duration::from_secs(90)
}
fn spec(p: Protocol, n: u8) -> SourceSpec {
    SourceSpec {
        epoch: 1,
        endpoint: match p {
            Http => Endpoint::Http {
                authority: "example.test:443".into(),
                tls: Some(1),
                credentials: 1,
            },
            Bt => Endpoint::Bt {
                swarm: [1; 32],
                verified: Some([n; 20]),
            },
            Ed2k => Endpoint::Ed2k {
                verified: Some([n; 16]),
                server: Some(addr(200)),
            },
        },
        scope: 1,
        routes: vec![Route {
            path: Path::Tcp,
            address: addr(n),
        }],
        expires: until(),
        private: false,
        invitation: None,
    }
}
fn invited(n: u8) -> SourceSpec {
    SourceSpec {
        invitation: Some(Invitation {
            epoch: 1,
            ticket: [n; 32],
            node: [n; 32],
            expires: until(),
        }),
        ..spec(Bt, n)
    }
}
fn start(l: Limits, p: Policy) -> (EngineHandle, JoinHandle<()>) {
    let (h, w) = EngineHandle::start(Config {
        slots: Slots {
            downloads: 4,
            uploads: 4,
        },
        queue_capacity: 16.try_into().unwrap(),
        completed_history: 16.try_into().unwrap(),
        windows: WindowConfig {
            requests: 12,
            task_requests: 6,
            bytes: 256,
            disk_jobs: 8,
            disk_high: 128,
            disk_low: 32,
        },
    })
    .unwrap();
    h.network().configure(l, p).unwrap();
    (h, w)
}
async fn close(h: EngineHandle, w: JoinHandle<()>) {
    let u = h.network().usage();
    assert_eq!(
        (u.streams, u.connected, u.dialing, u.negotiations, u.inbound),
        (0, 0, 0, 0, 0)
    );
    h.shutdown().await.unwrap();
    w.await.unwrap();
}
async fn apply(h: &EngineHandle, cmd: Command) -> Outcome {
    h.submit(cmd).await.unwrap().wait().await.unwrap()
}
async fn task(h: &EngineHandle, p: Protocol, n: &str) -> TaskId {
    let Outcome::Added(id) = apply(
        h,
        Command::Add {
            key: TaskKey {
                protocol: p,
                fingerprint: n.into(),
                destination: n.into(),
            },
            size: 64,
            paused: false,
        },
    )
    .await
    else {
        panic!()
    };
    id
}
async fn source(h: &EngineHandle, id: TaskId, spec: SourceSpec) -> Source {
    h.register_source(id, spec).await.unwrap()
}
async fn channel(h: &EngineHandle, src: Source) -> ChannelLease {
    h.channel(src, Download).await.unwrap()
}
fn proof(endpoint: Endpoint) -> Handshake {
    Handshake {
        endpoint,
        node: None,
        streams: 8.try_into().unwrap(),
    }
}

enum Reply {
    Ok,
    Fail(Failure),
    Stall,
    WrongNode,
}
#[derive(Default)]
struct Driver {
    replies: Mutex<VecDeque<Reply>>,
    calls: Mutex<Vec<Dial>>,
    started: Notify,
    release: Notify,
}
impl Driver {
    fn script(replies: impl IntoIterator<Item = Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
            ..Default::default()
        })
    }
    fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
    fn call(&self, i: usize) -> Dial {
        self.calls.lock().unwrap()[i].clone()
    }
}
impl Transport for Driver {
    fn connect(&self, plan: Dial) -> DriverFuture<'_, Handshake> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(plan.clone());
            self.started.notify_one();
            let action = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Reply::Ok);
            let mut h = proof(plan.endpoint);
            h.node = plan.node;
            match action {
                Reply::Ok => {}
                Reply::Fail(e) => return Err(e),
                Reply::Stall => self.release.notified().await,
                Reply::WrongNode => h.node = Some([0; 32]),
            }
            Ok(h)
        })
    }
}
#[derive(Default)]
struct Service {
    address: Option<SocketAddr>,
    count: AtomicUsize,
    failure: Option<Failure>,
    stalled: bool,
    started: Notify,
    last: Mutex<Option<Offer>>,
}
impl RendezvousProvider for Service {
    fn negotiate(&self, o: Offer) -> DriverFuture<'_, RoutePlan> {
        Box::pin(async move {
            self.count.fetch_add(1, Ordering::Relaxed);
            *self.last.lock().unwrap() = Some(o.clone());
            self.started.notify_one();
            if self.stalled {
                std::future::pending::<()>().await;
            }
            if let Some(reason) = self.failure {
                return Err(reason);
            }
            Ok(RoutePlan {
                attempt: o.attempt,
                epoch: o.epoch,
                node: o.invitation.node,
                address: self.address.unwrap_or_else(|| addr(201)),
            })
        })
    }
}
impl Service {
    fn calls(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }
}

#[tokio::test(start_paused = true)]
async fn management_inspects_peer_limits_only_through_the_current_task_connection() {
    let (h, w) = start(limits(), policy());
    let m = h.management();
    let bt = task(&h, Bt, "bt").await;
    let ed = task(&h, Ed2k, "ed").await;
    let src = source(&h, bt, spec(Bt, 3)).await;
    let lease = channel(&h, src).await;
    let id = lease.connect(Driver::script([]), None).await.unwrap();
    let peer = src.peer().unwrap();
    let scope = Scope::Peer(peer.protocol, peer.id, Download);
    h.bandwidth().set_limit(scope, Limit::Blocked);
    let views = m.connections(bt).await.unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!((views[0].id, views[0].peer), (id, Some(peer)));
    assert_eq!(m.session().await.unwrap().network.connected, 1);
    assert_eq!(m.traffic(ed, Download, Some(id)).await, Err(Error::Stale));
    assert!(!m.traffic(bt, Download, None).await.unwrap().blocked());
    let report = m.traffic(bt, Download, Some(id)).await.unwrap();
    assert!(report.blocked());
    assert_eq!(report.layers.len(), 5);
    assert_eq!(report.layers[4].scope, scope);
    assert_eq!(report.layers[4].saved, None);
    drop(lease);
    assert_eq!(m.traffic(bt, Download, Some(id)).await, Err(Error::Stale));
    assert!(m.connections(bt).await.unwrap().is_empty());
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn http_streams_share_one_connection_and_pausing_a_does_not_interrupt_b() {
    let (h, w) = start(limits(), policy());
    let a = task(&h, Http, "a").await;
    let b = task(&h, Http, "b").await;
    let one = channel(&h, source(&h, a, spec(Http, 1)).await).await;
    let two = channel(&h, source(&h, b, spec(Http, 1)).await).await;
    let driver = Driver::script([]);
    let id = one.connect(driver.clone(), None).await.unwrap();
    assert_eq!(two.connect(driver.clone(), None).await, Ok(id));
    assert_eq!(driver.count(), 1);
    assert_eq!(h.active().await.unwrap().downloads, 0);
    assert_eq!(h.network().usage().streams, 2);
    let m = h.management();
    for task in [a, b] {
        let views = m.connections(task).await.unwrap();
        assert_eq!(
            (views[0].id, views[0].peer, views[0].downloads),
            (id, None, 1)
        );
        assert_eq!(
            m.traffic(task, Download, Some(id))
                .await
                .unwrap()
                .layers
                .len(),
            4
        );
    }
    let pause = h.submit(Command::Pause(Target::Task(a))).await.unwrap();
    one.cancelled().await;
    assert!(!two.is_cancelled());
    drop(one);
    pause.wait().await.unwrap();
    assert_eq!(m.traffic(a, Download, Some(id)).await, Err(Error::Stale));
    assert!(m.traffic(b, Download, Some(id)).await.is_ok());
    assert_eq!(two.connection(), Some(id));
    assert!(!driver.call(0).cancel.is_cancelled());
    drop(two);
    assert!(driver.call(0).cancel.is_cancelled());
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn http_pool_isolates_credentials_tls_site_and_authorization_scope() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Http, "http").await;
    let driver = Driver::script([]);
    let mut channels = Vec::new();
    for (authority, tls, credentials, scope) in [
        ("x", Some(1), 1, 1),
        ("x", Some(2), 1, 1),
        ("x", Some(2), 2, 1),
        ("x", Some(2), 2, 2),
        ("y", Some(2), 2, 2),
    ] {
        let mut sp = spec(Http, 1);
        sp.scope = scope;
        sp.endpoint = Endpoint::Http {
            authority: authority.into(),
            tls,
            credentials,
        };
        let src = source(&h, id, sp).await;
        assert!(src.peer().is_none());
        let c = channel(&h, src).await;
        c.connect(driver.clone(), None).await.unwrap();
        channels.push(c);
    }
    assert_eq!(driver.count(), 5);
    let mut sp = spec(Http, 2);
    sp.endpoint = Endpoint::Http {
        authority: "x".into(),
        tls: None,
        credentials: 3,
    };
    let extra = channel(&h, source(&h, id, sp).await).await;
    assert_eq!(
        extra.connect(driver.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    drop(extra);
    drop(channels);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn peer_identity_scopes_bandwidth_but_does_not_merge_swarms_or_unverified_addresses() {
    let (h, w) = start(limits(), policy());
    let a = task(&h, Bt, "a").await;
    let b = task(&h, Bt, "b").await;
    let e = task(&h, Ed2k, "ed").await;
    let sa = source(&h, a, spec(Bt, 1)).await;
    assert_eq!(source(&h, a, spec(Bt, 1)).await, sa);
    let mut other = spec(Bt, 1);
    other.endpoint = Endpoint::Bt {
        swarm: [9; 32],
        verified: Some([1; 20]),
    };
    let sb = source(&h, b, other).await;
    assert_eq!(sa.peer(), sb.peer());
    assert_ne!(sa.peer(), source(&h, e, spec(Ed2k, 1)).await.peer());
    let peer = sa.peer().unwrap();
    assert_eq!(h.network().tasks(peer), vec![a, b]);
    let mut tmp = spec(Bt, 1);
    tmp.endpoint = Endpoint::Bt {
        swarm: [1; 32],
        verified: None,
    };
    assert_ne!(
        source(&h, a, tmp.clone()).await.peer(),
        source(&h, b, tmp).await.peer()
    );
    let driver = Driver::script([]);
    let ca = channel(&h, sa).await;
    let cb = channel(&h, sb).await;
    assert_ne!(
        ca.connect(driver.clone(), None).await.unwrap(),
        cb.connect(driver.clone(), None).await.unwrap()
    );
    let cap = Scope::Peer(Bt, peer.id, Download);
    let lease = ca.bind(h.download_ready(a).await.unwrap()).unwrap();
    let mut request = lease.try_reserve(DiskId(1), 0..8, until()).unwrap();
    h.bandwidth().set_limit(cap, Limit::Blocked);
    let blocked = tokio::spawn(async move { request.transfer(8, Ok).await });
    tokio::task::yield_now().await;
    assert!(!blocked.is_finished());
    h.network()
        .suspend(peer, Instant::now() + Duration::from_secs(1))
        .unwrap();
    assert_eq!(
        blocked.await.unwrap().unwrap_err().kind(),
        std::io::ErrorKind::Interrupted
    );
    assert!(ca.is_cancelled() && cb.is_cancelled());
    assert!(matches!(
        h.channel(sb, Download).await,
        Err(NetworkError::RetryAt(_))
    ));
    drop((ca, cb, lease));
    advance(Duration::from_secs(1)).await;
    drop(channel(&h, sb).await);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn bidirectional_bt_counts_once_and_stopping_sharing_leaves_download_alive() {
    let (h, w) = start(limits(), policy());
    let id = task(&h, Bt, "bt").await;
    let s = source(&h, id, spec(Bt, 5)).await;
    assert_eq!(
        h.channel(s, Upload).await.err(),
        Some(NetworkError::Control(Error::NotVerified))
    );
    let d = h.download_ready(id).await.unwrap();
    h.verified(&d, 0..32).await.unwrap();
    let down = channel(&h, s).await;
    let up = h.channel(s, Upload).await.unwrap();
    let driver = Driver::script([]);
    let cid = down.connect(driver.clone(), None).await.unwrap();
    assert_eq!(up.connect(driver, None).await, Ok(cid));
    assert_eq!(h.network().usage().connected, 1);
    let views = h.network().connections(id);
    assert_eq!(views.len(), 1);
    assert_eq!((views[0].downloads, views[0].uploads), (1, 1));
    assert_eq!(h.active().await.unwrap().uploads, 0);
    let stop = h.submit(Command::Sharing(id, false)).await.unwrap();
    up.cancelled().await;
    assert!(!down.is_cancelled());
    drop(up);
    stop.wait().await.unwrap();
    assert_eq!(down.connection(), Some(cid));
    assert_eq!(h.network().connections(id)[0].uploads, 0);
    h.verified(&d, 32..64).await.unwrap();
    h.complete(&d).await.unwrap();
    assert!(down.is_cancelled());
    drop((d, down));
    close(h, w).await;
}
