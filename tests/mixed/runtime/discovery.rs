//! 仅使用回环引导节点，记录实际发包的本机端口。
use super::*;
use download_kernel::bt::dht;
use tokio::net::UdpSocket;

struct Discovery {
    dht: UdpSocket,
    kad: UdpSocket,
    server: TcpListener,
    utp: UdpSocket,
}

fn local() -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0)
}

fn address(s: &UdpSocket) -> SocketAddrV4 {
    let SocketAddr::V4(a) = s.local_addr().unwrap() else {
        unreachable!()
    };
    a
}

impl Discovery {
    async fn new() -> Self {
        let dht = UdpSocket::bind(local()).await.unwrap();
        let kad = UdpSocket::bind(local()).await.unwrap();
        let server = tracker::server().await;
        let utp = UdpSocket::bind(local()).await.unwrap();
        Self {
            dht,
            kad,
            server,
            utp,
        }
    }

    fn bt(&self) -> Arc<rt::BtConfig> {
        let settings = dht::Settings {
            bootstrap: vec![address(&self.dht)],
            peer_id: OUR,
            port: 6881.try_into().unwrap(),
            node: Arc::new(|a| a.ip().is_loopback()),
            peer: Arc::new(|a| a.ip().is_loopback()),
        };
        Arc::new(rt::BtConfig {
            dht: Some(Arc::new(rt::BtDht::new(local(), settings))),
            utp: Some(Arc::new(rt::BtUtp::new(
                local().into(),
                Arc::new(|a| a.ip().is_loopback()),
            ))),
            ..bt_config()
        })
    }

    fn ed(&self, sites: &Sites) -> Arc<rt::Ed2kConfig> {
        let mut cfg = sites.ed_config();
        cfg.direct.clear();
        cfg.kad = Some(Arc::new(rt::Ed2kKad {
            local: local(),
            settings: download_kernel::ed2k::kad::Settings {
                id: [3; 16],
                tcp_port: cfg.connection.port,
                bootstrap: vec![address(&self.kad)],
                allow: cfg.allow.clone(),
            },
        }));
        cfg.server = Some(Arc::new(rt::Ed2kServer {
            settings: server::Settings {
                user_hash: cfg.connection.user_hash,
                port: cfg.connection.port,
                servers: vec![addr(&self.server)],
                allow: cfg.allow.clone(),
                keep_alive: None,
            },
            policy: Default::default(),
        }));
        Arc::new(cfg)
    }
}

async fn add(
    sites: &Sites,
    app: &rt::Runtime,
    bt: Arc<rt::BtConfig>,
    ed: Arc<rt::Ed2kConfig>,
) -> Tasks {
    Tasks {
        http: app
            .add_http(&sites.url(), sites.dir.path().join("http"), DISK, false)
            .await
            .unwrap(),
        bt: app.add_bt(sites.source(false), bt, false).await.unwrap(),
        ed: app
            .add_ed2k(ed_link(), sites.dir.path().join("ed"), ed, false)
            .await
            .unwrap(),
    }
}

async fn source(udp: &UdpSocket) -> SocketAddr {
    let (n, from) = timeout(TIME, udp.recv_from(&mut [0; 2048]))
        .await
        .unwrap()
        .unwrap();
    assert!(n > 0);
    from
}

#[tokio::test]
async fn p2p_off_blocks_all_discovery_and_ports_while_http_can_finish() {
    let sites = Sites::new().await;
    let services = Discovery::new().await;
    let mut cfg = settings();
    cfg.policy.p2p = false;
    let app = sites.open(cfg).await;
    let mut tasks = add(&sites, &app, services.bt(), services.ed(&sites)).await;
    let mut s = sites.request().await;
    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")
        .await
        .unwrap();
    tasks
        .states(
            rt::HttpState::Completed,
            rt::BtState::Blocked,
            rt::Ed2kState::Blocked,
        )
        .await;
    let state = app.management().session().await.unwrap();
    let n = state.network;
    assert!(!n.utp_bound && !n.dht_bound && !n.kad_bound && !n.ed2k_server);
    assert_eq!((n.discoveries, n.kad_queries, n.dialing), (0, 0, 0));
    assert!(services.dht.try_recv_from(&mut [0]).is_err());
    assert!(services.kad.try_recv_from(&mut [0]).is_err());
    assert!(services.utp.try_recv_from(&mut [0]).is_err());
    app.shutdown().await.unwrap();
    assert!(
        timeout(Duration::from_millis(50), async {
            tokio::select! {
                _ = sites.tracker.accept()=>(),
                _ = services.server.accept()=>(),
            }
        })
        .await
        .is_err()
    );
}

#[tokio::test]
async fn shared_discovery_ports_are_reusable_after_shutdown_even_with_config_and_observers_held() {
    let sites = Sites::new().await;
    let services = Discovery::new().await;
    let app = sites.open(settings()).await;
    let bt = services.bt();
    let ed = services.ed(&sites);
    let mut tasks = add(&sites, &app, bt.clone(), ed.clone()).await;
    // 让 Tracker 返回回环对端。收到首包后，既能确认 started 已生效，也能取得实际绑定端口。
    let peer = tracker::compact(services.utp.local_addr().unwrap());
    let (dht, kad, utp, mut server, mut web, ()) = tokio::join!(
        source(&services.dht),
        source(&services.kad),
        source(&services.utp),
        next(&services.server),
        sites.request(),
        sites.announce("started", &peer)
    );
    assert_eq!(ed::read(&mut server).await.1, 1);
    let n = app.management().session().await.unwrap().network;
    assert!(n.utp_bound && n.dht_bound && n.kad_bound && n.ed2k_server);
    let (closed, ()) = timeout(TIME, async {
        tokio::join!(app.shutdown(), sites.announce("stopped", &[]))
    })
    .await
    .unwrap();
    closed.unwrap();
    // 返回后立即重绑，中间不让出执行权给监听任务。
    for port in [dht, kad, utp] {
        std::net::UdpSocket::bind(port).unwrap_or_else(|e| panic!("未释放端口 {port}，{e}"));
    }
    tokio::join!(eof(&mut server), eof(&mut web));
    tasks
        .states(
            rt::HttpState::Closed,
            rt::BtState::Closed,
            rt::Ed2kState::Closed,
        )
        .await;
    drop((bt, ed));
}
