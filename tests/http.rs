//! 在本机回环地址运行真实 HTTP/1.1 和 HTTP/2 服务，每项测试独占任务库和输出目录。
#[path = "http/framing.rs"]
mod framing;
#[path = "http/multiplex.rs"]
mod multiplex;
#[path = "http/names.rs"]
mod names;
#[path = "http/pieces.rs"]
mod pieces;
#[path = "http/ranges.rs"]
mod ranges;
#[path = "http/resume.rs"]
mod resume;
#[path = "http/runtime.rs"]
mod runtime;
#[path = "http/wire.rs"]
mod wire;

mod common;
#[path = "common/http.rs"]
mod peer;
use common::{TIME, limits};
use download_kernel::{
    Direction::{Download as Down, Upload},
    Download, EngineHandle, Error, Scope, Share, TaskId,
    controller::{Command, Target},
    http::{Client, Config as HttpConfig, HttpError},
    network::Policy,
    transfer::{DiskId, WindowConfig},
};
use peer::*;
use std::{fs, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinHandle,
    time::{Instant, timeout},
};
#[path = "common/tls.rs"]
mod tls;
use tls::{CERT, tls_server};
use tokio_rustls::TlsAcceptor;

const DISK: DiskId = DiskId(1);

struct Fixture {
    dir: TempDir,
    h: EngineHandle,
    w: JoinHandle<()>,
}
impl Fixture {
    async fn new() -> Self {
        Self::open(tempfile::tempdir().unwrap()).await
    }
    async fn open(dir: TempDir) -> Self {
        let (h, w) = common::open(
            &dir,
            limits(),
            WindowConfig {
                requests: 8,
                task_requests: 4,
                bytes: 128,
                disk_jobs: 4,
                disk_high: 64,
                disk_low: 32,
            },
        )
        .await;
        Self { dir, h, w }
    }
    async fn add(&self, c: &Client, url: &str) -> TaskId {
        c.add(&self.h, url, self.dir.path().join("output"), false)
            .await
            .unwrap()
    }
    fn bytes(&self) -> Vec<u8> {
        fs::read(self.dir.path().join("output")).unwrap()
    }
    async fn close(self) -> TempDir {
        assert_eq!(self.h.window_usage().bytes, 0);
        assert_eq!(self.h.active().await.unwrap().downloads, 0);
        let net = self.h.network().usage();
        assert_eq!((net.connected, net.streams, net.dialing), (0, 0, 0));
        self.h.shutdown().await.unwrap();
        self.w.await.unwrap();
        self.dir
    }
}
fn client() -> Client {
    Client::new(config()).unwrap()
}

fn run_job(f: &Fixture, c: &Client, id: TaskId, url: &str) -> JoinHandle<Result<(), HttpError>> {
    let h = f.h.clone();
    let c = c.clone();
    let url = url.to_owned();
    tokio::spawn(async move { c.run(&h, id, &url, DISK, Instant::now() + TIME).await })
}

async fn server(replies: Vec<&'static str>) -> (String, JoinHandle<Vec<String>>) {
    let (listener, addr) = listen().await;
    let job = tokio::spawn(async move {
        let mut requests = Vec::new();
        for reply in replies {
            let (socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
            requests.push(exchange(socket, reply).await);
        }
        requests
    });
    (
        format!("http://{addr}/path/data?token=local-secret#fragment"),
        job,
    )
}

#[tokio::test]
async fn single_get_counts_payload_and_keeps_url_out_of_storage() {
    let f = Fixture::new().await;
    let (url, job) = server(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nETag: \"test\"\r\n\r\nhello world",
    ])
    .await;
    let c = client();
    let id = f.add(&c, &url).await;
    c.run(&f.h, id, &url, DISK, Instant::now() + TIME)
        .await
        .unwrap();
    let req = &job.await.unwrap()[0];
    assert!(req.starts_with("GET /path/data?token=local-secret HTTP/1.1\r\nHost: 127.0.0.1:"));
    assert!(!req.contains("#fragment"));
    assert_eq!(f.bytes(), b"hello world");
    let t = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (
            t.selected_size,
            t.written,
            t.recoverable,
            t.download,
            t.share
        ),
        (Some(11), 11, 11, Download::Completed, Share::Unsupported)
    );
    let bw = f.h.bandwidth();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 11);
    assert_eq!(bw.usage(Scope::Direction(Upload)).transferred, 0);
    assert_eq!(bw.control_usage(Upload).messages.transferred, 1);
    let dir = f.close().await;
    let db = fs::read(dir.path().join("kernel.db")).unwrap();
    assert!(!String::from_utf8_lossy(&db).contains("local-secret"));
    let f = Fixture::open(dir).await;
    assert_eq!(
        f.h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}

fn acceptor() -> TlsAcceptor {
    tls_server(Vec::new())
}

#[tokio::test]
async fn https_requires_valid_chain_then_transfers_through_tls() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("https://{addr}/file");
    let tls = acceptor();
    let job = tokio::spawn(async move {
        assert!(
            tls.accept(listener.accept().await.unwrap().0)
                .await
                .is_err()
        );
        let stream = tls
            .accept(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        exchange(stream, "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecure").await
    });
    let c = client();
    let id = f.add(&c, &url).await;
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Network(
            download_kernel::network::NetworkError::Failed(
                download_kernel::network::Failure::Credentials
            )
        ))
    );
    assert!(f.bytes().is_empty());
    let c = Client::with_trusted_roots(config(), vec![CERT.to_vec()]).unwrap();
    c.run(&f.h, id, &url, DISK, Instant::now() + TIME)
        .await
        .unwrap();
    assert!(job.await.unwrap().starts_with("GET /file HTTP/1.1"));
    assert_eq!(f.bytes(), b"secure");
    f.close().await;
}
