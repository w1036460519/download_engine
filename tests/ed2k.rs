//! 独立按线格式拼接 TCP 和 UDP 报文。每例独占内核、临时文件和回环端口。
#[path = "ed2k/blocks.rs"]
mod blocks;
#[path = "common/churn.rs"]
mod churn;
mod common;
#[path = "common/ed2k.rs"]
mod peer;
use peer::*;
#[path = "ed2k/ident.rs"]
mod ident;
#[path = "ed2k/integrity.rs"]
mod integrity;
#[path = "ed2k/kad.rs"]
mod kad;
#[path = "ed2k/negotiation.rs"]
mod negotiation;
#[path = "ed2k/obfuscation.rs"]
mod obfuscation;
#[path = "ed2k/peers.rs"]
mod peers;
#[path = "ed2k/queue.rs"]
mod queue;
#[path = "ed2k/runtime.rs"]
mod runtime;
#[path = "ed2k/server.rs"]
mod server;
#[path = "ed2k/sources.rs"]
mod sources;
use download_kernel::{
    Direction::{Download as Down, Upload},
    Download, EngineHandle, Error, Scope, Share,
    controller::{Command, Target},
    ed2k::{BLOCK_SIZE, Config, Ed2kError, Link, PART_SIZE, PeerState, Task},
    transfer::WindowConfig,
};

use std::{fs, io, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, timeout},
};

struct Fixture {
    dir: TempDir,
    h: EngineHandle,
    worker: JoinHandle<()>,
}
impl Fixture {
    async fn open(dir: TempDir) -> Self {
        let mut limits = common::limits();
        limits.inbound = 5;
        limits.task_streams = 8;
        let (h, worker) = common::open(
            &dir,
            limits,
            WindowConfig {
                requests: 16,
                task_requests: 8,
                bytes: 2 * 1024 * 1024,
                disk_jobs: 8,
                disk_high: 1024 * 1024,
                disk_low: 512 * 1024,
            },
        )
        .await;
        Self { dir, h, worker }
    }
    async fn new() -> Self {
        Self::open(tempfile::tempdir().unwrap()).await
    }
    async fn add(&self, link: &str) -> Task {
        Link::parse(link)
            .unwrap()
            .add(&self.h, self.dir.path().join("out"), false)
            .await
            .unwrap()
    }
    async fn small(&self, data: &[u8]) -> Task {
        self.add(&url(data.len() as u64, digest(data))).await
    }
    fn bytes(&self) -> Vec<u8> {
        fs::read(self.dir.path().join("out")).unwrap()
    }
    async fn close(self) -> TempDir {
        let net = self.h.network().usage();
        assert_eq!((net.connected, net.streams, net.dialing), (0, 0, 0));
        let active = self.h.active().await.unwrap();
        assert_eq!((active.downloads, active.uploads), (0, 0));
        let window = self.h.window_usage();
        assert_eq!((window.requests, window.bytes, window.waiting), (0, 0, 0));
        self.h.shutdown().await.unwrap();
        self.worker.await.unwrap();
        self.dir
    }
}

async fn inbound(t: &Task) -> (TcpStream, Job) {
    inbound_with(t, config()).await
}
async fn start(t: &Task, root: Hash) -> (TcpStream, Job) {
    let (mut s, job) = dial(t).await;
    identify(&mut s, root).await;
    assert_eq!(read(&mut s).await, (BASE, 0x54, root.to_vec()));
    s.write_all(&packet(BASE, 0x55, &[])).await.unwrap();
    (s, job)
}
async fn seed(f: &Fixture, data: &[u8]) -> Task {
    let root = digest(data);
    let t = f.small(data).await;
    let (mut s, job) = start(&t, root).await;
    assert_eq!(
        read(&mut s).await,
        (BASE, 0x47, ranges(root, 0, data.len() as u32))
    );
    s.write_all(&response(root, 0, data)).await.unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x56, vec![]));
    job.await.unwrap().unwrap();
    t
}

#[tokio::test]
async fn split_headers_and_coalesced_frames_finish_then_serve_checked_bytes() {
    let f = Fixture::new().await;
    let root = digest(b"abcdef");
    let t = f.small(b"abcdef").await;
    let (mut s, job) = start(&t, root).await;
    assert_eq!(read(&mut s).await, (BASE, 0x47, ranges(root, 0, 6)));
    let mut parts = response(root, 0, b"ab");
    parts.extend(response(root, 2, b"cdef"));
    s.write_all(&parts).await.unwrap();
    assert_eq!(read(&mut s).await, (BASE, 0x56, vec![]));
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdef");
    let (mut other, j) = inbound(&t).await;
    let mut requests = packet(BASE, 0x4f, &root);
    requests.extend(packet(BASE, 0x54, &root));
    other.write_all(&requests).await.unwrap();
    let mut state = root.to_vec();
    state.extend([0, 0]);
    assert_eq!(read(&mut other).await, (BASE, 0x50, state));
    assert_eq!(read(&mut other).await.1, 0x60);
    assert_eq!(read(&mut other).await, (BASE, 0x55, vec![]));
    other
        .write_all(&packet(BASE, 0x47, &ranges(root, 1, 4)))
        .await
        .unwrap();
    let (p, op, bytes) = read(&mut other).await;
    assert_eq!(packet(p, op, &bytes), response(root, 1, b"bcd"));
    other.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    j.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!(
        (state.download, state.uploaded, state.share),
        (Download::Completed, 3, Share::Available)
    );
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 6);
    f.close().await;
}
