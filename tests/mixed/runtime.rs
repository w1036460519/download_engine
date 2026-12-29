//! A1.2.4 只在应用边界操作任务。所有连接均由运行时启动，测试仅控制回环对端。
use super::*;
use bt::OUR;
use download_kernel::{
    Management, SharePolicy, bt::tracker::Client as Tracker, ed2k::server, runtime as rt,
};
use std::{
    net::{SocketAddr, SocketAddrV4},
    sync::Arc,
};
#[path = "../common/runtime.rs"]
mod app;
use app::command;
#[path = "runtime/discovery.rs"]
mod discovery;
#[path = "runtime/lifecycle.rs"]
mod lifecycle;
#[path = "../common/tracker.rs"]
mod tracker;
#[path = "runtime/traffic.rs"]
mod traffic;

fn settings() -> rt::Config {
    let mut network = common::limits();
    network.inbound = 2;
    let mut config = app::settings(
        network,
        WindowConfig {
            requests: 8,
            task_requests: 3,
            bytes: 8 * BLOCK,
            disk_jobs: 8,
            disk_high: 8 * BLOCK,
            disk_low: 4 * BLOCK,
        },
        TIME,
    );
    config.controller.slots = SLOTS;
    config.http = Client::new(download_kernel::http::Config {
        block_size: BLOCK.try_into().unwrap(),
        ..http::config()
    })
    .unwrap();
    config
}

async fn next(site: &TcpListener) -> TcpStream {
    let (s, _) = timeout(TIME, site.accept()).await.unwrap().unwrap();
    s.set_nodelay(true).unwrap();
    s
}

async fn eof(s: &mut TcpStream) {
    match timeout(TIME, s.read(&mut [0])).await.unwrap() {
        Ok(0) => (),
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => (),
        r => panic!("连接未撤销，收到 {r:?}"),
    }
}

fn addr(l: &TcpListener) -> SocketAddrV4 {
    let SocketAddr::V4(a) = l.local_addr().unwrap() else {
        unreachable!()
    };
    a
}

fn bt_config() -> rt::BtConfig {
    rt::BtConfig {
        connection: bt::config(),
        tracker: Some(Tracker::new(tracker::settings()).unwrap()),
        dht: None,
        pex: None,
        utp: None,
        session_timeout: TIME,
    }
}

fn ed_link() -> Link {
    Link::parse(&ed::url(BLOCK as u64, ed::digest(&LAST_ED))).unwrap()
}

struct Sites {
    dir: TempDir,
    web: TcpListener,
    tracker: TcpListener,
    bt: TcpListener,
    ed: TcpListener,
}

struct Tasks {
    http: rt::HttpTask,
    bt: rt::BtTask,
    ed: rt::Ed2kTask,
}

impl Tasks {
    fn ids(&self) -> [TaskId; 3] {
        [self.http.id(), self.bt.id(), self.ed.id()]
    }

    async fn states(&mut self, h: rt::HttpState, b: rt::BtState, e: rt::Ed2kState) {
        let wait = async {
            tokio::try_join!(
                self.http.wait_for(|s| *s == h),
                self.bt.wait_for(|s| *s == b),
                self.ed.wait_for(|s| *s == e)
            )
        };
        let result = timeout(TIME, wait).await;
        assert!(
            matches!(result, Ok(Ok(_))),
            "期望 {:?}，实际 {:?}，来源错误 {:?}",
            (h, b, e),
            (self.http.state(), self.bt.state(), self.ed.state()),
            (self.bt.last_error(), self.ed.last_error())
        );
    }
}

impl Sites {
    async fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            web: tracker::server().await,
            tracker: tracker::server().await,
            bt: tracker::server().await,
            ed: tracker::server().await,
        }
    }
    async fn open(&self, config: rt::Config) -> rt::Runtime {
        rt::Runtime::open_trial(config, self.dir.path())
            .await
            .unwrap()
    }
    fn url(&self) -> String {
        format!("http://{}/file", addr(&self.web))
    }
    fn torrent(&self, private: bool) -> Torrent {
        tracker::metainfo_with_trackers(
            &[tracker::endpoint(&self.tracker)],
            private,
            bt::single(&LAST_BT, BLOCK),
        )
    }
    fn source(&self, private: bool) -> rt::BtSource {
        rt::BtSource::Torrent {
            torrent: self.torrent(private),
            entries: vec![Entry::Selected {
                path: self.dir.path().join("bt"),
                length: BLOCK as u64,
                share: true,
            }],
        }
    }
    fn ed_config(&self) -> rt::Ed2kConfig {
        rt::Ed2kConfig {
            connection: download_kernel::ed2k::Config {
                compression: false,
                ..ed::config()
            },
            allow: Arc::new(|a| a.ip().is_loopback()),
            direct: vec![addr(&self.ed)],
            server: None,
            kad: None,
            exchange: false,
            udp_reask: false,
            incoming: None,
            session_timeout: TIME,
        }
    }
    async fn add(&self, app: &rt::Runtime, paused: bool) -> Tasks {
        let url = self.url();
        let (h, b, e) = tokio::join!(
            app.add_http(&url, self.dir.path().join("http"), DISK, paused),
            app.add_bt(self.source(true), Arc::new(bt_config()), paused),
            app.add_ed2k(
                ed_link(),
                self.dir.path().join("ed"),
                Arc::new(self.ed_config()),
                paused
            )
        );
        Tasks {
            http: h.unwrap(),
            bt: b.unwrap(),
            ed: e.unwrap(),
        }
    }
    async fn request(&self) -> TcpStream {
        let mut s = next(&self.web).await;
        let request = timeout(TIME, http::exchange(&mut s, "")).await.unwrap();
        assert!(request.starts_with("GET /file HTTP/1.1\r\n"));
        s
    }
    async fn announce(&self, event: &str, peers: &[u8]) {
        let head = tracker::reply(&self.tracker, &tracker::response(peers)).await;
        assert!(head.contains(&format!("event={event}")), "{head}");
    }
    async fn bt_socket(&self) -> TcpStream {
        self.announce("started", &tracker::compact(self.bt.local_addr().unwrap()))
            .await;
        let mut s = next(&self.bt).await;
        let mut hello = [0; 68];
        timeout(TIME, s.read_exact(&mut hello))
            .await
            .unwrap()
            .unwrap();
        let hash = self.torrent(true).info_hash();
        assert_eq!(hello.as_slice(), bt::advertised(hash, OUR));
        s.write_all(&bt::handshake(hash, bt::THEIR)).await.unwrap();
        bt::start(&mut s, 0x80, 0).await;
        assert_eq!(bt::read(&mut s).await, bt::request(6, 0, 0, BLOCK as u32));
        s
    }
    async fn ed_socket(&self) -> TcpStream {
        let mut s = next(&self.ed).await;
        assert_eq!(ed::read(&mut s).await.1, 1);
        s.write_all(&ed::hello(true)).await.unwrap();
        let root = ed::digest(&LAST_ED);
        ed::identify(&mut s, root).await;
        assert_eq!(ed::read(&mut s).await, (ed::BASE, 0x54, root.to_vec()));
        s.write_all(&ed::packet(ed::BASE, 0x55, &[])).await.unwrap();
        assert_eq!(
            ed::read(&mut s).await,
            (ed::BASE, 0x47, ed::ranges(root, 0, BLOCK as u32))
        );
        s
    }
}

async fn set_limit(m: &Management, scope: Scope, limit: Limit) {
    let expected = m.limit(scope).await.unwrap().saved.map(|v| v.revision);
    timeout(
        TIME,
        m.submit(Command::SetLimit {
            scope,
            expected,
            limit,
        })
        .await
        .unwrap()
        .wait(),
    )
    .await
    .unwrap()
    .unwrap();
}
