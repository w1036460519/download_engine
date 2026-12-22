//! 独立的 TCP 测试对端，直接拼接报文并检查收到的字节，不复用被测编解码器。
#[path = "common/churn.rs"]
mod churn;
mod common;
#[path = "common/bt.rs"]
mod peer;
#[path = "common/tls.rs"]
mod tls;
use peer::*;
#[path = "bt/bitfield.rs"]
mod bitfield;
#[path = "bt/concurrency.rs"]
mod concurrency;
#[path = "bt/control.rs"]
mod control;
#[path = "bt/dht.rs"]
mod dht;
#[path = "bt/discovery.rs"]
mod discovery;
#[path = "bt/encoding.rs"]
mod encoding;
#[path = "bt/exchange.rs"]
mod exchange;
#[path = "bt/hybrid.rs"]
mod hybrid;
#[path = "bt/magnet.rs"]
mod magnet;
#[path = "bt/metadata.rs"]
mod metadata;
#[path = "bt/mse.rs"]
mod mse;
#[path = "bt/pex.rs"]
mod pex;
#[path = "bt/runtime.rs"]
mod runtime;
#[path = "bt/tracker.rs"]
mod tracker;
#[path = "bt/utp.rs"]
mod utp;
#[path = "bt/v2.rs"]
mod v2;
use common::TIME;
use download_kernel::{
    Direction::{Download as Down, Upload},
    Download, EngineHandle, Scope, Share,
    bt::{BtError, Config, Task, Torrent},
    controller::{Command, Target},
    storage::Entry,
    transfer::WindowConfig,
};
use sha1::{Digest, Sha1};
use std::{fs, io, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, timeout},
};

fn parts_path(f: &Fixture) -> std::path::PathBuf {
    let paths: Vec<_> = fs::read_dir(f.dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|v| v == "parts"))
        .collect();
    assert_eq!(paths.len(), 1);
    paths[0].clone()
}

struct Fixture {
    dir: TempDir,
    h: EngineHandle,
    worker: JoinHandle<()>,
}
impl Fixture {
    async fn open(dir: TempDir) -> Self {
        Self::with_disk_window(dir, 64 * 1024).await
    }
    async fn with_disk_window(dir: TempDir, bytes: usize) -> Self {
        let mut limits = common::limits();
        limits.inbound = 4;
        let (h, worker) = common::open(
            &dir,
            limits,
            WindowConfig {
                requests: 16,
                task_requests: 8,
                bytes: 128 * 1024,
                disk_jobs: 8,
                disk_high: bytes,
                disk_low: bytes / 2,
            },
        )
        .await;
        Self { dir, h, worker }
    }
    async fn new() -> Self {
        Self::open(tempfile::tempdir().unwrap()).await
    }
    fn selected(&self, name: &str, length: u64) -> Entry {
        Entry::Selected {
            path: self.dir.path().join(name),
            length,
            share: true,
        }
    }
    async fn task(&self, data: &[u8], size: usize) -> Task {
        Torrent::parse(&single(data, size))
            .unwrap()
            .add(
                &self.h,
                vec![self.selected("out", data.len() as u64)],
                false,
            )
            .await
            .unwrap()
    }
    /// 通过实际磁盘窗口提交部分进度，用于离线检查重开后的授权。
    async fn commit_piece(
        &self,
        id: download_kernel::TaskId,
        start: u64,
        data: &[u8],
        evidence: download_kernel::storage::Evidence,
    ) {
        let lease = self.h.download_ready(id).await.unwrap();
        let range = start..start + data.len() as u64;
        let mut request = lease
            .try_reserve(
                download_kernel::transfer::DiskId(1),
                range.clone(),
                Instant::now() + TIME,
            )
            .unwrap();
        while !request.remaining().is_empty() {
            request.transfer(data.len(), Ok).await.unwrap();
        }
        self.h.write(request, data.to_vec()).await.unwrap();
        self.h
            .verify_unit(
                &lease,
                download_kernel::storage::Unit {
                    range,
                    sha256: encoding::digest(data),
                    evidence,
                },
            )
            .await
            .unwrap();
    }
    /// 只请求一个字节，也必须核对恢复记录对应的整片，失败不能交付任何正文。
    async fn reject_stale_upload(&self, id: download_kernel::TaskId, start: u64) {
        let range = start..start + 1;
        let upload = self.h.upload_ready(id, range.clone()).await.unwrap();
        let request = upload
            .try_reserve(
                download_kernel::transfer::DiskId(1),
                range,
                Instant::now() + TIME,
            )
            .unwrap();
        assert_eq!(
            self.h.read_upload(request).await.err(),
            Some(download_kernel::Error::FileChanged)
        );
        drop(upload);
        assert_eq!(self.h.snapshot(id).await.unwrap().task.uploaded, 0);
    }
    async fn close(self) -> TempDir {
        assert_eq!(self.h.window_usage().bytes, 0);
        let active = self.h.active().await.unwrap();
        assert_eq!((active.downloads, active.uploads), (0, 0));
        let net = self.h.network().usage();
        assert_eq!(net.discoveries, 0);
        assert_eq!((net.connected, net.streams, net.dialing), (0, 0, 0));
        self.h.shutdown().await.unwrap();
        self.worker.await.unwrap();
        self.dir
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_connection_shares_verified_piece_while_downloading_then_continues_seeding() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &[2]).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [1]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &request(6, 0, 1, 2)).await;
    assert_eq!(read(&mut s).await, piece(0, 1, b"bc"));
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.recoverable, state.shareable, state.uploaded),
        (4, 4, 2)
    );
    assert_ne!(state.download, Download::Completed);
    send(&mut s, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &request(6, 1, 0, 4)).await;
    assert_eq!(read(&mut s).await, piece(1, 0, b"efgh"));
    drop(s);
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.share, state.uploaded),
        (Download::Completed, Share::Available, 6)
    );
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdefgh");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 8);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
        6
    );
    f.close().await;
}

// 两个独立任务通过入站、出站会话传输，下载完成后关闭连接，避免做种等待超时。
async fn transfer_between(seed: &Task, download: &Task, handle: &EngineHandle) {
    transfer_with(seed, download, handle, config(), config(), None).await;
}

async fn stop_on_completion(download: &Task, handle: &EngineHandle) {
    handle
        .submit(Command::Policy(
            download.id(),
            download_kernel::SharePolicy::StopOnCompletion,
        ))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
}

async fn transfer_with(
    seed: &Task,
    download: &Task,
    handle: &EngineHandle,
    incoming: Config,
    outgoing: Config,
    swarm: Option<download_kernel::bt::Swarm>,
) {
    stop_on_completion(download, handle).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let deadline = Instant::now() + TIME;
    let (incoming, outgoing) = tokio::join!(
        async {
            let (stream, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
            seed.accept(stream, incoming, deadline).await
        },
        async {
            let cfg = Config {
                peer_id: THEIR,
                expected_peer: Some(OUR),
                ..outgoing
            };
            match swarm {
                Some(version) => download.connect_via(version, addr, cfg, deadline).await,
                None => download.connect(addr, cfg, deadline).await,
            }
        }
    );
    outgoing.unwrap();
    incoming.unwrap();
}

// 只向单任务测试专用的临时库注入损坏断点。调用前必须关闭原来的内核。
fn replace_unit(dir: &TempDir, unit: &download_kernel::storage::Unit) {
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE units SET proof=?1 WHERE start=?2",
            rusqlite::params![
                serde_json::to_vec(unit).unwrap(),
                unit.range.start.to_be_bytes()
            ]
        )
        .unwrap(),
        1
    );
}
