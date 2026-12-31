//! HTTP/1.1 真实长 Range 请求。让服务端决定哪一片先返回，检查磁盘、实时位置和重启断点。
use super::*;
use download_kernel::Limit;
use std::{io::Write, ops::Range};
use tokio::net::{TcpListener, TcpStream};

const MIB: usize = 1024 * 1024;
const WINDOW: usize = 64 * 1024;
const SYNC: usize = 512 * 1024;

async fn open(dir: TempDir) -> Fixture {
    let (h, w) = common::open(
        &dir,
        download_kernel::network::Limits {
            connections: 10,
            per_task: 10,
            per_origin: 10,
            per_ip: 10,
            task_streams: 10,
            dialing: 10,
            sources: 16,
            ..limits()
        },
        WindowConfig {
            requests: 10,
            task_requests: 10,
            bytes: MIB,
            // 收齐十个请求头再回应，每个请求在这段时间内占一个磁盘窗口。
            disk_jobs: 10,
            disk_high: MIB,
            disk_low: MIB / 2,
        },
    )
    .await;
    Fixture { dir, h, w }
}

struct FileServer {
    listener: TcpListener,
    total: usize,
    client: Client,
    id: TaskId,
    url: String,
}

struct Request {
    socket: TcpStream,
    span: Range<usize>,
    total: usize,
}

impl Request {
    // 不同片使用不同内容，覆盖、错位、丢区间都能通过最终文件直接发现。
    async fn body(&mut self, offset: usize, length: usize) {
        let data = vec![b'a' + (offset / MIB) as u8; length];
        timeout(TIME, self.socket.write_all(&data))
            .await
            .unwrap()
            .unwrap();
    }

    async fn send_prefix(&mut self, length: usize) {
        assert!(length <= self.span.len());
        let head = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nETag: \"v1\"\r\n\r\n",
            self.span.start,
            self.span.end - 1,
            self.total,
            self.span.len()
        );
        self.socket.write_all(head.as_bytes()).await.unwrap();
        self.body(self.span.start, length).await;
    }

    async fn finish(mut self) {
        self.send_prefix(self.span.len()).await;
    }

    async fn expect_closed(mut self) {
        assert_eq!(
            timeout(TIME, self.socket.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}

impl FileServer {
    async fn new(f: &Fixture, count: usize) -> Self {
        let (listener, addr) = listen().await;
        let url = format!("http://{addr}/file");
        let client = Client::new(HttpConfig {
            block_size: WINDOW.try_into().unwrap(),
            ..config()
        })
        .unwrap()
        .with_parallelism(10.try_into().unwrap());
        let id = f.add(&client, &url).await;
        Self {
            listener,
            total: count * MIB,
            client,
            id,
            url,
        }
    }

    fn run(&self, f: &Fixture) -> JoinHandle<Result<(), HttpError>> {
        run_job(f, &self.client, self.id, &self.url)
    }

    async fn request(&self, probe: bool) -> Request {
        let (span, socket) = ranges::read_range(&self.listener, probe).await;
        Request {
            socket,
            span,
            total: self.total,
        }
    }

    async fn probe(&self) {
        let request = self.request(true).await;
        assert_eq!(request.span, 0..WINDOW);
        request.finish().await;
    }

    // 在任何一片响应之前先收齐所有请求，串行下载或连接复用无法通过此检查。
    async fn batch<const N: usize>(&self) -> [Request; N] {
        self.probe().await;
        let mut requests = Vec::new();
        for _ in 0..N {
            requests.push(self.request(false).await);
        }
        requests.sort_by_key(|r| r.span.start);
        for (i, request) in requests.iter().enumerate() {
            assert_eq!(request.span, (i * MIB).max(WINDOW)..(i + 1) * MIB);
        }
        requests.try_into().unwrap_or_else(|_| unreachable!())
    }

    fn check_file(&self, f: &Fixture) {
        let bytes = f.bytes();
        assert_eq!(bytes.len(), self.total);
        for (i, part) in bytes.chunks(MIB).enumerate() {
            assert!(
                part.iter().all(|&v| v == b'a' + i as u8),
                "片 {i} 数据不匹配"
            );
        }
    }

    async fn wait_piece(&self, f: &Fixture, index: usize, written: usize, next: usize) {
        timeout(TIME, async {
            loop {
                let pieces = f.h.http_pieces(self.id).await.unwrap();
                let piece = &pieces[index];
                assert!(
                    piece.start <= piece.next
                        && piece.next <= piece.written
                        && piece.written <= piece.end
                );
                if (piece.written, piece.next) == (written as u64, next as u64) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn ten_long_requests_use_ten_connections_and_one_download_slot() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let s = FileServer::new(&f, 10).await;
    let job = s.run(&f);
    let requests = s.batch::<10>().await;
    assert_eq!(f.h.active().await.unwrap().downloads, 1);
    assert_eq!(f.h.network().usage().connected, 10);
    assert_eq!(f.h.http_pieces(s.id).await.unwrap().len(), 10);
    assert!(f.h.window_usage().bytes <= 10 * WINDOW);
    for r in requests.into_iter().rev() {
        r.finish().await;
    }
    job.await.unwrap().unwrap();
    s.check_file(&f);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        s.total as u128
    );
    f.close().await;
}

#[tokio::test]
async fn completing_the_tail_first_keeps_the_hole_and_only_retries_the_failed_piece() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let s = FileServer::new(&f, 3).await;
    let job = s.run(&f);
    let [mut a, b, c] = s.batch().await;
    c.finish().await;
    s.wait_piece(&f, 2, s.total, s.total).await;
    // 文件末尾已经写满，首片仍然缺数据。
    assert_eq!(f.bytes().len(), s.total);
    let state = f.h.snapshot(s.id).await.unwrap().task;
    assert_ne!(state.download, Download::Completed);
    assert_eq!(state.written, (WINDOW + MIB) as u64);
    a.send_prefix(17).await;
    drop(a);
    // 首片断开应先保存自己的断点，中间片原来的请求仍可完成。
    s.wait_piece(&f, 0, WINDOW + 17, WINDOW + 17).await;
    b.finish().await;
    assert_eq!(job.await.unwrap(), Err(HttpError::Incomplete));
    assert_eq!(
        f.h.snapshot(s.id).await.unwrap().task.recoverable,
        (WINDOW + 17 + 2 * MIB) as u64
    );

    let job = s.run(&f);
    let retry = s.request(false).await;
    assert_eq!(retry.span, WINDOW + 17..MIB);
    retry.finish().await;
    job.await.unwrap().unwrap();
    s.check_file(&f);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        s.total as u128
    );
    f.close().await;
}

#[tokio::test]
async fn threshold_advances_only_its_piece_and_pause_saves_all_offsets_for_restart() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let s = FileServer::new(&f, 3).await;
    let job = s.run(&f);
    let [a, mut b, mut c] = s.batch().await;
    c.send_prefix(31).await;
    s.wait_piece(&f, 2, 2 * MIB + 31, 2 * MIB).await;
    b.send_prefix(SYNC).await;
    s.wait_piece(&f, 1, MIB + SYNC, MIB + SYNC).await;
    // 同一文件被同步后，末片的逻辑断点不能由中间片代为推进。
    assert_eq!(
        f.h.http_pieces(s.id).await.unwrap()[2].next,
        (2 * MIB) as u64
    );
    b.body(MIB + SYNC, MIB - SYNC).await;
    s.wait_piece(&f, 1, 2 * MIB, 2 * MIB).await;

    let pause =
        f.h.submit(Command::Pause(Target::Task(s.id)))
            .await
            .unwrap();
    timeout(TIME, pause.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(HttpError::Cancelled));
    a.expect_closed().await;
    c.expect_closed().await;
    let dir = f.close().await;
    // 模拟进程意外终止后，实际文件比最后保存的游标多出一段未确认的内容。
    fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("output"))
        .unwrap()
        .write_all(b"unconfirmed")
        .unwrap();
    let f = open(dir).await;
    let restored = f.h.http_pieces(s.id).await.unwrap();
    assert_eq!(restored.len(), 3);
    for (piece, offset) in restored.iter().zip([WINDOW, 2 * MIB, 2 * MIB + 31]) {
        assert_eq!(piece.next, offset as u64);
        assert_eq!(piece.written, piece.next);
    }
    f.h.submit(Command::Resume(Target::Task(s.id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let job = s.run(&f);
    let mut requested = Vec::new();
    for _ in 0..2 {
        let r = s.request(false).await;
        requested.push(r.span.clone());
        r.finish().await;
    }
    requested.sort_by_key(|r| r.start);
    assert_eq!(requested, [WINDOW..MIB, 2 * MIB + 31..3 * MIB]);
    job.await.unwrap().unwrap();
    s.check_file(&f);
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        (2 * MIB - WINDOW - 31) as u128
    );
    f.close().await;
}

#[tokio::test]
async fn full_replacement_or_416_cancels_other_requests_and_discards_synced_tail() {
    for rejected in [false, true] {
        let f = open(tempfile::tempdir().unwrap()).await;
        let s = FileServer::new(&f, 3).await;
        let job = s.run(&f);
        let [a, mut b, c] = s.batch().await;
        c.finish().await;
        s.wait_piece(&f, 2, s.total, s.total).await;
        if rejected {
            b.socket.write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */0\r\nContent-Length: 0\r\n\r\n").await.unwrap();
            let (stream, _) = timeout(TIME, s.listener.accept()).await.unwrap().unwrap();
            let head = exchange(stream, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
            assert!(!head.contains("Range:"));
        } else {
            b.socket
                .write_all(b"HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nContent-Length: 3\r\n\r\nnew")
                .await
                .unwrap();
        }
        a.expect_closed().await;
        job.await.unwrap().unwrap();
        let expected = if rejected {
            b"".as_slice()
        } else {
            b"new".as_slice()
        };
        assert_eq!(f.bytes(), expected);
        assert!(f.h.http_pieces(s.id).await.unwrap().len() <= 1);
        let state = f.h.snapshot(s.id).await.unwrap().task;
        assert_eq!(state.recoverable, expected.len() as u64);
        assert_eq!(state.download, Download::Completed);
        f.close().await;
    }
}

#[tokio::test]
async fn one_connection_budget_serializes_long_ranges_without_deadlock() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let mut cap = limits();
    cap.per_task = 1;
    f.h.network().configure(cap, Policy::default()).unwrap();
    let s = FileServer::new(&f, 3).await;
    let job = s.run(&f);
    s.probe().await;
    let mut spans = Vec::new();
    for _ in 0..3 {
        let r = s.request(false).await;
        assert_eq!(f.h.network().usage().connected, 1);
        spans.push(r.span.clone());
        r.finish().await;
    }
    job.await.unwrap().unwrap();
    spans.sort_by_key(|span| span.start);
    assert_eq!(spans, [WINDOW..MIB, MIB..2 * MIB, 2 * MIB..3 * MIB]);
    s.check_file(&f);
    f.close().await;
}

#[tokio::test]
async fn blocking_the_task_stalls_all_pieces_and_unblocking_uses_the_same_requests() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let s = FileServer::new(&f, 2).await;
    let job = s.run(&f);
    let mut requests = s.batch::<2>().await;
    let scope = Scope::Task(s.id, Down);
    let bw = f.h.bandwidth();
    // 先让两路都进入正文读取，避免在等待响应头时关掉带宽开关。
    for (i, r) in requests.iter_mut().enumerate() {
        r.send_prefix(1).await;
        s.wait_piece(&f, i, r.span.start + 1, r.span.start).await;
    }
    bw.set_limit(scope, Limit::Blocked);
    for r in &mut requests {
        r.body(r.span.start + 1, 1).await;
    }
    timeout(TIME, async {
        while bw.waiting(scope) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bw.usage(scope).transferred, (WINDOW + 2) as u128);
    for (i, r) in requests.iter().enumerate() {
        let piece = f.h.http_pieces(s.id).await.unwrap()[i];
        assert_eq!(piece.written, r.span.start as u64 + 1);
    }
    bw.set_limit(scope, Limit::Unlimited);
    for mut r in requests {
        r.body(r.span.start + 2, r.span.len() - 2).await;
    }
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(scope).transferred, s.total as u128);
    s.check_file(&f);
    f.close().await;
}

#[tokio::test]
async fn retry_after_overrides_a_broken_piece_and_releases_other_requests() {
    let f = open(tempfile::tempdir().unwrap()).await;
    let s = FileServer::new(&f, 3).await;
    let job = s.run(&f);
    let [mut a, mut b, c] = s.batch().await;
    a.send_prefix(17).await;
    drop(a);
    s.wait_piece(&f, 0, WINDOW + 17, WINDOW + 17).await;
    b.socket
        .write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 4\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), job).await.unwrap().unwrap(),
        Err(HttpError::RetryAfter {
            status: 429,
            delay: Duration::from_secs(4)
        })
    );
    c.expect_closed().await;
    assert_eq!(
        f.h.snapshot(s.id).await.unwrap().task.recoverable,
        (WINDOW + 17) as u64
    );
    f.close().await;
}

#[tokio::test]
async fn runtime_retries_the_failed_range_while_another_range_is_still_running() {
    use download_kernel::runtime::{HttpState, Runtime};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = runtime::settings();
    cfg.controller.windows.bytes = 384 * 1024;
    cfg.controller.windows.disk_high = MIB;
    cfg.controller.windows.disk_low = MIB / 2;
    cfg.http = Client::new(HttpConfig {
        block_size: WINDOW.try_into().unwrap(),
        ..config()
    })
    .unwrap()
    .with_parallelism(2.try_into().unwrap());
    let app = Runtime::open_task_scoped(cfg, dir.path()).await.unwrap();
    let (listener, addr) = listen().await;
    let path = dir.path().join("out");
    let mut task = app
        .add_http(&format!("http://{addr}/file"), path.clone(), DISK, false)
        .await
        .unwrap();
    let next = async |probe| {
        let (span, socket) = ranges::read_range(&listener, probe).await;
        Request {
            span,
            socket,
            total: 2 * MIB,
        }
    };
    next(true).await.finish().await;
    let (a, b) = (next(false).await, next(false).await);
    let (slow, mut broken) = if a.span.start == MIB { (b, a) } else { (a, b) };
    broken.send_prefix(8192).await;
    drop(broken);
    let retry = timeout(TIME, next(false)).await.unwrap();
    assert_eq!(retry.span, MIB + 8192..2 * MIB);
    retry.finish().await;
    slow.finish().await;
    timeout(TIME, task.wait_for(|s| *s == HttpState::Completed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fs::read(path).unwrap(),
        [vec![b'a'; MIB], vec![b'b'; MIB]].concat()
    );
    app.shutdown().await.unwrap();
}
