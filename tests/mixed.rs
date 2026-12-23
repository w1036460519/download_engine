//! T1 在同一持久化内核上运行五条实际 TCP 连接。三个来源和两个取数方均由测试控制。
#[path = "common/bt.rs"]
mod bt;
mod common;
#[path = "mixed/control.rs"]
mod control;
#[path = "common/ed2k.rs"]
mod ed;
#[path = "common/bencode.rs"]
mod encoding;
#[path = "common/http.rs"]
mod http;
#[path = "mixed/peers.rs"]
mod peers;
#[path = "mixed/rates.rs"]
mod rates;
#[path = "mixed/runtime.rs"]
mod runtime;

use common::TIME;
use download_kernel::{
    Bandwidth,
    Direction::{Download as Down, Upload},
    Download, EngineHandle, Error, Limit,
    Protocol::{Bt, Ed2k, Http},
    Scope, Share, TaskId,
    bt::{BtError, Task as BtTask, Torrent},
    controller::{Command, Slots, Target},
    ed2k::{Ed2kError, Link, Task as EdTask},
    http::{Client, HttpError},
    storage::Entry,
    transfer::{DiskId, DiskUsage, WindowConfig, WindowUsage},
};
use peers::{Connections, Peer};
use std::{fs, io, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, timeout},
};

const DISK: DiskId = DiskId(1);
const BLOCK: usize = 16 * 1024;
const FIRST_BT: [u8; BLOCK] = [b'B'; BLOCK];
const LAST_BT: [u8; BLOCK] = [b'b'; BLOCK];
const LAST_ED: [u8; BLOCK] = [b'e'; BLOCK];
const LAST_HTTP: [u8; BLOCK] = [b'h'; BLOCK];
const SLOTS: Slots = Slots {
    downloads: 3,
    uploads: 2,
};

fn rate(bytes_per_second: u64, burst: u64) -> Limit {
    Limit::Rate {
        bytes_per_second: bytes_per_second.try_into().unwrap(),
        burst: burst.try_into().unwrap(),
    }
}

async fn wait_for(label: &str, mut ready: impl FnMut() -> bool) {
    timeout(TIME, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("等待超时，{label}"));
}

struct Fixture {
    dir: TempDir,           // 临时库和三份独立输出
    worker: JoinHandle<()>, // 控制器工作线程
    h: EngineHandle,        // 五条连接共用的内核
    bw: Bandwidth,          // 正文计量与控制预算
    capacity: usize,        // 全局可驻留的完整块数
    http: TaskId,           // HTTP 任务
    client: Client,         // 只准访问本机的 HTTP 客户端
    listener: TcpListener,  // 续传时保留同一个端口
    bt: BtTask,             // 两片 v1 种子
    ed: EdTask,             // 一个完整 ED2K 片和一个短片
    hashes: [ed::Hash; 2],  // 独立生成的分片摘要
    root: ed::Hash,         // 文件哈希
}

impl Fixture {
    async fn open(capacity: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut limits = common::limits();
        limits.inbound = 2;
        let (h, worker) = common::open(
            &dir,
            limits,
            WindowConfig {
                requests: 5,
                task_requests: 2,
                bytes: capacity * BLOCK,
                disk_jobs: 5,
                disk_high: 5 * BLOCK,
                disk_low: 4 * BLOCK,
            },
        )
        .await;
        h.submit(Command::SetSlots(SLOTS))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let client = Client::new(download_kernel::http::Config {
            block_size: BLOCK.try_into().unwrap(),
            ..http::config()
        })
        .unwrap();
        let (listener, addr) = http::listen().await;
        let http = client
            .add(
                &h,
                &format!("http://{addr}/file"),
                dir.path().join("http"),
                false,
            )
            .await
            .unwrap();
        let content = [FIRST_BT, LAST_BT].concat();
        let bt = Torrent::parse(&bt::single(&content, BLOCK))
            .unwrap()
            .add(
                &h,
                vec![Entry::Selected {
                    path: dir.path().join("bt"),
                    length: content.len() as u64,
                    share: true,
                }],
                false,
            )
            .await
            .unwrap();
        let hashes = [ed::digest(&vec![b'E'; ed::PART]), ed::digest(&LAST_ED)];
        let root = ed::digest(hashes.as_flattened());
        let ed = Link::parse(&ed::url((ed::PART + BLOCK) as u64, root))
            .unwrap()
            .add(&h, dir.path().join("ed"), false)
            .await
            .unwrap();
        Self {
            dir,
            worker,
            bw: h.bandwidth(),
            h,
            capacity,
            http,
            client,
            listener,
            bt,
            ed,
            hashes,
            root,
        }
    }

    async fn apply(&self, command: Command) {
        let receipt = self.h.submit(command).await.unwrap();
        timeout(TIME, receipt.wait()).await.unwrap().unwrap();
    }

    async fn start(&self) -> Connections {
        self.start_with_bt_idle(TIME).await
    }

    async fn start_with_bt_idle(&self, idle: Duration) -> Connections {
        let ed_down = self.ed_source().await;
        let bt_down = self.bt_source(false).await;
        let http = self.http_source(false).await;
        let bt_up = self.bt_requester(idle).await;
        let ed_up = self.ed_requester().await;
        wait_for("三路下载都在等待末块", || {
            self.h.window_usage().requests == 3
        })
        .await;
        for (id, written, verified, shareable) in [
            (self.http, BLOCK, 0, 0),
            (self.bt.id(), BLOCK, BLOCK, BLOCK),
            (self.ed.id(), ed::PART, ed::PART, ed::PART),
        ] {
            let s = self.h.snapshot(id).await.unwrap().task;
            assert_eq!(
                (s.written, s.recoverable, s.shareable),
                (written as u64, verified as u64, shareable as u64)
            );
            assert_ne!(s.download, Download::Completed);
        }
        // 所有数据已经可用才进入竞争。先将速率压到 1 B/s，按实际等待数同步，不依赖固定休眠。
        self.bw.set_limit(Scope::Combined, rate(1, 1));
        let mut c = Connections {
            http,
            bt_down,
            ed_down,
            bt_up,
            ed_up,
        };
        c.offer(self.root).await;
        wait_for("正文令牌和窗口申请均已入队", || {
            self.bw.waiting(Scope::Combined) == self.capacity
                && self.h.window_usage().waiting == 5 - self.capacity
        })
        .await;
        let net = self.h.network().usage();
        assert_eq!((net.connected, net.inbound), (5, 2));
        assert_eq!(self.h.active().await.unwrap(), SLOTS);
        assert_eq!(
            self.h.window_usage(),
            WindowUsage {
                bytes: self.capacity * BLOCK,
                requests: self.capacity,
                waiting: 5 - self.capacity
            }
        );
        assert_eq!(
            self.h.disk_usage(DISK),
            DiskUsage {
                jobs: self.capacity,
                bytes: self.capacity * BLOCK,
                throttled: self.capacity == 5
            }
        );
        assert_eq!(self.bw.waiting(Scope::Direction(Down)), 3);
        assert_eq!(self.bw.waiting(Scope::Direction(Upload)), self.capacity - 3);
        c
    }

    async fn drained(&self) {
        assert_eq!(self.h.window_usage(), WindowUsage::default());
        assert_eq!(self.h.disk_usage(DISK), DiskUsage::default());
        assert_eq!(
            self.h.active().await.unwrap(),
            Slots {
                downloads: 0,
                uploads: 0
            }
        );
        let n = self.h.network().usage();
        assert_eq!(
            (n.connected, n.streams, n.inbound, n.dialing, n.draining),
            (0, 0, 0, 0, 0)
        );
        assert_eq!(self.bw.waiting(Scope::Combined), 0);
        for direction in [Down, Upload] {
            let control = self.bw.control_usage(direction);
            assert_eq!(
                (control.waiting, control.messages.held, control.bytes.held),
                (0, 0, 0)
            );
            assert_eq!(self.bw.usage(Scope::Direction(direction)).held, 0);
            for (p, t) in [(Http, self.http), (Bt, self.bt.id()), (Ed2k, self.ed.id())] {
                assert_eq!(self.bw.usage(Scope::Protocol(p, direction)).held, 0);
                assert_eq!(self.bw.usage(Scope::Task(t, direction)).held, 0);
            }
        }
        assert_eq!(self.bw.usage(Scope::Combined).held, 0);
    }

    async fn check_http_bt(&self) {
        assert_eq!(
            fs::read(self.dir.path().join("bt")).unwrap(),
            [FIRST_BT, LAST_BT].concat()
        );
        assert_eq!(
            fs::read(self.dir.path().join("http")).unwrap(),
            [[b'H'; BLOCK], LAST_HTTP].concat()
        );
        for (id, share) in [
            (self.http, Share::Unsupported),
            (self.bt.id(), Share::Available),
        ] {
            let s = self.h.snapshot(id).await.unwrap().task;
            assert_eq!(
                (s.download, s.share, s.recoverable),
                (Download::Completed, share, (2 * BLOCK) as u64)
            );
        }
    }

    async fn close(self) {
        self.drained().await;
        self.h.shutdown().await.unwrap();
        self.worker.await.unwrap();
    }
}
