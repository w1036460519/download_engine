//! 按真实请求的偏移独立选择响应，控制先后顺序。每个测试使用不同回环端口。
use super::*;
use download_kernel::Limit;
use tokio::net::{TcpListener, TcpStream};

fn parallel() -> Client {
    client().with_parallelism(3.try_into().unwrap())
}

async fn request(listener: &TcpListener, first: bool) -> (usize, TcpStream) {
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
        assert_eq!(end.parse::<usize>().unwrap(), start + 3);
        assert_eq!(head.contains("If-Range: \"v1\""), !first);
        (start, socket)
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

async fn batch(listener: &TcpListener) -> [TcpStream; 3] {
    let (start, first) = request(listener, true).await;
    assert_eq!(start, 0);
    respond(first, 0, 16, "abcd").await;
    let mut slots = Vec::new();
    for _ in 0..3 {
        slots.push(request(listener, false).await);
    }
    slots.sort_by_key(|(start, _)| *start);
    assert_eq!(slots.iter().map(|v| v.0).collect::<Vec<_>>(), [4, 8, 12]);
    let [a, b, c]: [_; 3] = slots.try_into().unwrap();
    [a.1, b.1, c.1]
}
async fn transferred(f: &Fixture, n: u128) {
    timeout(TIME, async {
        while f.h.bandwidth().usage(Scope::Direction(Down)).transferred < n {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn out_of_order_segments_keep_their_windows_until_a_contiguous_commit() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = parallel();
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let [a, b, d] = batch(&listener).await;
    assert_eq!(f.h.active().await.unwrap().downloads, 1);
    assert_eq!(f.h.network().usage().connected, 3);
    respond(d, 12, 16, "mnop").await;
    respond(b, 8, 16, "ijkl").await;
    transferred(&f, 12).await;
    assert_eq!(f.bytes(), b"abcd");
    assert_eq!(f.h.window_usage().bytes, 12);
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 4);
    respond(a, 4, 16, "efgh").await;
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefghijklmnop");
    assert_eq!(
        f.h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}

#[tokio::test]
async fn pause_drops_disjoint_segments_and_resume_rechecks_the_original_version() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = parallel();
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let [mut a, b, mut d] = batch(&listener).await;
    respond(b, 8, 16, "ijkl").await;
    transferred(&f, 8).await;
    let pause = f.h.submit(Command::Pause(Target::Task(id))).await.unwrap();
    timeout(TIME, pause.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(HttpError::Cancelled));
    assert_eq!(a.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(d.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(f.bytes(), b"abcd");
    let f = Fixture::open(f.close().await).await;
    f.h.submit(Command::Resume(Target::Task(id)))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let job = run_job(&f, &c, id, &url);
    let (pos, s) = request(&listener, false).await;
    assert_eq!(pos, 4);
    respond(s, 4, 16, "efgh").await;
    for _ in 0..2 {
        let (pos, s) = request(&listener, false).await;
        respond(s, pos, 16, if pos == 8 { "ijkl" } else { "mnop" }).await;
    }
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefghijklmnop");
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        12
    );
    f.close().await;
}

#[tokio::test]
async fn midflight_full_response_revokes_old_ranges_before_replacing_output() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = parallel();
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let [mut a, mut b, d] = batch(&listener).await;
    respond(d, 12, 16, "mnop").await;
    transferred(&f, 8).await;
    b.write_all(b"HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nContent-Length: 3\r\n\r\nnew")
        .await
        .unwrap();
    job.await.unwrap().unwrap();
    assert_eq!(a.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(f.bytes(), b"new");
    assert!(f.h.units(id).await.unwrap().is_empty());
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 3);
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
async fn one_connection_budget_serializes_ranges_without_abandoning_the_task() {
    let f = Fixture::new().await;
    let mut cap = limits();
    cap.per_task = 1;
    f.h.network().configure(cap, Policy::default()).unwrap();
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = parallel();
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    for (i, bytes) in ["abcd", "efgh", "ijkl", "mnop"].into_iter().enumerate() {
        let (start, socket) = request(&listener, i == 0).await;
        assert_eq!(start, 4 * i);
        assert_eq!(f.h.network().usage().connected, 1);
        respond(socket, start, 16, bytes).await;
    }
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefghijklmnop");
    f.close().await;
}

#[tokio::test]
async fn blocking_the_task_stalls_all_live_ranges_and_unblocking_refills_the_window() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = client().with_parallelism(2.try_into().unwrap());
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (_, first) = request(&listener, true).await;
    respond(first, 0, 16, "abcd").await;
    let a = request(&listener, false).await;
    let b = request(&listener, false).await;
    let scope = Scope::Task(id, Down);
    let bw = f.h.bandwidth();
    bw.set_limit(scope, Limit::Blocked);
    for (pos, socket) in [a, b] {
        respond(socket, pos, 16, if pos == 4 { "efgh" } else { "ijkl" }).await;
    }
    timeout(TIME, async {
        while bw.waiting(scope) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bw.usage(scope).transferred, 4);
    assert_eq!(f.bytes(), b"abcd");
    bw.set_limit(scope, Limit::Unlimited);
    let (pos, socket) = request(&listener, false).await;
    assert_eq!(pos, 12);
    respond(socket, pos, 16, "mnop").await;
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(scope).transferred, 16);
    assert_eq!(f.bytes(), b"abcdefghijklmnop");
    f.close().await;
}

#[tokio::test]
async fn midflight_416_closes_the_other_requests_and_retries_without_a_range() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/file");
    let c = parallel();
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let [mut a, mut b, mut d] = batch(&listener).await;
    b.write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */0\r\nContent-Length: 0\r\n\r\n").await.unwrap();
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    assert_eq!(a.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(d.read(&mut [0]).await.unwrap(), 0);
    let head = exchange(&mut socket, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
    assert!(!head.contains("Range:"));
    job.await.unwrap().unwrap();
    assert!(f.bytes().is_empty());
    assert!(f.h.units(id).await.unwrap().is_empty());
    assert_eq!(
        f.h.snapshot(id).await.unwrap().task.download,
        Download::Completed
    );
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
