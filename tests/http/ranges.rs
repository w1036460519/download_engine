//! 按真实请求的偏移独立选择响应，控制先后顺序。每个测试使用不同回环端口。
use super::*;
use download_kernel::Limit;
use std::ops::Range;
use tokio::net::{TcpListener, TcpStream};

fn parallel() -> Client {
    client().with_parallelism(3.try_into().unwrap())
}

async fn request(listener: &TcpListener, first: bool) -> (usize, TcpStream) {
    let (span, socket) = read_range(listener, first).await;
    assert_eq!(span.len(), 4);
    (span.start, socket)
}

/// 按请求头返回 Rust 使用的半开区间，同时检查最初探测和后续有条件请求的区别。
pub(super) async fn read_range(listener: &TcpListener, first: bool) -> (Range<usize>, TcpStream) {
    timeout(TIME, async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let head = exchange(&mut socket, "").await;
        assert!(head.starts_with("GET /file "));
        let range = head
            .lines()
            .find_map(|s| s.strip_prefix("Range: bytes="))
            .unwrap();
        let (start, end) = range.split_once('-').unwrap();
        let start = start.parse::<usize>().unwrap();
        let end = end.parse::<usize>().unwrap() + 1;
        assert!(end > start);
        assert_eq!(head.contains("If-Range: \"v1\""), !first);
        (start..end, socket)
    })
    .await
    .unwrap()
}
async fn respond(mut socket: TcpStream, start: usize, total: usize, data: &str) {
    let end = start + data.len() - 1;
    let bytes = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nETag: \"v1\"\r\n\r\n{data}",
        data.len()
    );
    socket.write_all(bytes.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn broken_first_range_syncs_the_received_prefix_before_retry() {
    let f = Fixture::new().await;
    let (url, job) = server(vec![
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nContent-Length: 4\r\nETag: \"v1\"\r\n\r\nab",
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 2-7/8\r\nContent-Length: 6\r\nETag: \"v1\"\r\n\r\ncdefgh",
    ])
    .await;
    let c = parallel();
    let id = f.add(&c, &url).await;
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Incomplete)
    );
    assert_eq!(f.bytes(), b"ab");
    let task = f.h.snapshot(id).await.unwrap().task;
    assert_eq!((task.written, task.recoverable), (2, 2));
    run_job(&f, &c, id, &url).await.unwrap().unwrap();
    let headers = job.await.unwrap();
    assert!(headers[0].contains("Range: bytes=0-3"));
    assert!(headers[1].contains("Range: bytes=2-7\r\nIf-Range: \"v1\""));
    assert_eq!(f.bytes(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn full_piece_with_unfinished_chunked_response_cannot_be_marked_complete() {
    let f = Fixture::new().await;
    let (url, job) = server(vec![
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/8\r\nContent-Length: 4\r\nETag: \"v1\"\r\n\r\nabcd",
        // 文件长度已满足，HTTP 分块仍缺少结尾的零长度块。
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/8\r\nTransfer-Encoding: chunked\r\nETag: \"v1\"\r\n\r\n4\r\nefgh\r\n",
    ]).await;
    let c = parallel();
    let id = f.add(&c, &url).await;
    assert_eq!(
        run_job(&f, &c, id, &url).await.unwrap(),
        Err(HttpError::Incomplete)
    );
    job.await.unwrap();
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_ne!(state.download, Download::Completed);
    assert!(state.recoverable < 8);
    let pieces = f.h.http_pieces(id).await.unwrap();
    assert_eq!(pieces.len(), 1);
    assert!(pieces[0].next < pieces[0].end);
    f.close().await;
}

#[tokio::test]
async fn weak_probe_and_416_each_allow_one_unconditional_get() {
    for reply in [
        "HTTP/1.1 206 Partial Content\r\nETag: W/\"x\"\r\nContent-Range: bytes 0-3/9\r\nContent-Length: 4\r\n\r\nxxxx",
        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */0\r\nContent-Length: 0\r\n\r\n",
    ] {
        let f = Fixture::new().await;
        let (url, server) = server(vec![
            reply,
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nnew",
        ])
        .await;
        let c = parallel();
        let id = f.add(&c, &url).await;
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME)
            .await
            .unwrap();
        let req = server.await.unwrap();
        assert!(req[0].contains("Range: bytes=0-3"));
        assert!(!req[1].contains("Range:"));
        assert_eq!(f.bytes(), b"new");
        assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 3);
        f.close().await;
    }
}

#[tokio::test]
async fn changed_validator_wrong_length_or_shifted_range_cannot_commit() {
    for (tag, range) in [
        ("\"v2\"", "4-7/8"),
        ("\"v1\"", "3-6/8"),
        ("\"v1\"", "4-7/9"),
        ("\"v1\"", "4-6/8"),
    ] {
        let f = Fixture::new().await;
        let (listener, addr) = listen().await;
        let url = format!("http://{addr}/file");
        let c = parallel();
        let id = f.add(&c, &url).await;
        let job = run_job(&f, &c, id, &url);
        let (_, socket) = request(&listener, true).await;
        respond(socket, 0, 8, "abcd").await;
        let (_, mut socket) = request(&listener, false).await;
        socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {range}\r\nContent-Length: 4\r\nETag: {tag}\r\n\r\nXXXX").as_bytes()).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(HttpError::Range));
        assert_eq!(f.bytes(), b"abcd");
        assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 4);
        f.close().await;
    }
}

#[tokio::test]
async fn gate_closed_between_range_admission_and_reservation_waits_for_reopen() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let scope = Scope::Direction(Down);
    let mut cfg = config();
    let approve = cfg.policy;
    let armed = Arc::new(AtomicBool::new(false));
    let once = armed.clone();
    let bandwidth = f.h.bandwidth();
    // 通过目标复核回调精确模拟开关变化，避免依赖网络或定时器竞争。
    cfg.policy = Arc::new(move |url, addr| {
        if once.swap(false, Ordering::AcqRel) {
            bandwidth.set_limit(scope, Limit::Blocked);
        }
        approve(url, addr)
    });
    let c = Client::new(cfg)
        .unwrap()
        .with_parallelism(2.try_into().unwrap());
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (_, socket) = request(&listener, true).await;
    armed.store(true, Ordering::Release);
    respond(socket, 0, 8, "abcd").await;
    timeout(TIME, async {
        while armed.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.bytes(), b"abcd");
    f.h.bandwidth().set_limit(scope, Limit::Unlimited);
    let (start, socket) = request(&listener, false).await;
    assert_eq!(start, 4);
    respond(socket, start, 8, "efgh").await;
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn gate_closed_while_awaiting_headers_can_reopen_or_be_cancelled() {
    for (c, pause) in [(client(), false), (parallel(), false), (parallel(), true)] {
        let f = Fixture::new().await;
        let (listener, addr) = listen().await;
        let url = format!("http://{addr}/file");
        let id = f.add(&c, &url).await;
        let job = run_job(&f, &c, id, &url);
        let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        let head = exchange(&mut socket, "").await;
        let scope = Scope::Task(id, Down);
        let bw = f.h.bandwidth();
        bw.set_limit(scope, Limit::Blocked);
        if head.contains("Range:") {
            respond(socket, 0, 4, "data").await;
        } else {
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")
                .await
                .unwrap();
        }
        timeout(TIME, async {
            while f.h.active().await.unwrap().downloads != 1 {
                assert!(!job.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(f.h.window_usage().bytes, 0);
        assert_eq!(bw.usage(scope).transferred, 0);
        assert!(f.bytes().is_empty());
        if pause {
            let op = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
            timeout(TIME, op.wait()).await.unwrap().unwrap();
            assert_eq!(job.await.unwrap(), Err(HttpError::Cancelled));
            assert!(f.bytes().is_empty());
        } else {
            bw.set_limit(scope, Limit::Unlimited);
            job.await.unwrap().unwrap();
            assert_eq!(f.bytes(), b"data");
        }
        f.close().await;
    }
}
