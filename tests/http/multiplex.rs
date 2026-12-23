//! 真实 HTTP/2 服务端逐条接收 TLS 连接，确保每次 GET 独占一条连接。
use super::*;
use bytes::Bytes;
use download_kernel::Limit;
use h2::{RecvStream, SendStream, server::SendResponse};
use http::{Request, Response};
use std::future::poll_fn;
use tokio::sync::mpsc;

type Incoming = (Request<RecvStream>, SendResponse<Bytes>);

#[path = "multiplex/framing.rs"]
mod framing;

struct Server {
    base: String,                      // 唯一回环来源
    streams: mpsc::Receiver<Incoming>, // 每条连接只接受一个请求
    job: JoinHandle<()>,               // 等待连接驱动关闭
}

impl Server {
    async fn open() -> Self {
        let (listener, addr) = listen().await;
        let (tx, streams) = mpsc::channel(8);
        let tls = tls_server(vec![b"h2".to_vec()]);
        let job = tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! {
                    _ = tx.closed() => break,
                    accepted = listener.accept() => accepted.unwrap().0,
                };
                let tls = tls.clone();
                let tx = tx.clone();
                clients.spawn(async move {
                    let stream = tls.accept(socket).await.unwrap();
                    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
                    let mut connection = h2::server::handshake(stream).await.unwrap();
                    let incoming = connection.accept().await.unwrap().unwrap();
                    tx.send(incoming).await.unwrap();
                    // 持续驱动服务端发送数据。客户端必须关闭连接，不能在这里再发送 GET。
                    assert!(!matches!(connection.accept().await, Some(Ok(_))));
                });
            }
            while let Some(client) = clients.join_next().await {
                client.unwrap();
            }
        });
        Self {
            base: format!("https://{addr}"),
            streams,
            job,
        }
    }

    async fn next(&mut self) -> Incoming {
        let incoming = timeout(TIME, self.streams.recv()).await.unwrap().unwrap();
        assert_eq!(incoming.0.version(), http::Version::HTTP_2);
        assert_eq!(incoming.0.headers()["accept-encoding"], "identity");
        assert!(!incoming.0.headers().contains_key("connection"));
        incoming
    }

    async fn close(self) {
        drop(self.streams);
        timeout(TIME, self.job).await.unwrap().unwrap();
    }
}

fn trusted() -> Client {
    Client::with_trusted_roots(config(), vec![CERT.to_vec()]).unwrap()
}

#[tokio::test]
async fn runtime_h2_keeps_the_rejection_when_server_delay_exceeds_budget() {
    use download_kernel::runtime::{HttpState, Runtime};
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server::open().await;
    let mut settings = super::runtime::settings();
    settings.http = trusted();
    let app = Runtime::open_trial(settings, dir.path()).await.unwrap();
    let mut task = app
        .add_http(
            &format!("{}/busy", server.base),
            dir.path().join("h2"),
            DISK,
            false,
        )
        .await
        .unwrap();
    let (_, mut tx) = server.next().await;
    tx.send_response(
        Response::builder()
            .status(503)
            .header("retry-after", "60")
            .body(())
            .unwrap(),
        true,
    )
    .unwrap();
    let state = timeout(TIME, task.wait_for(|s| matches!(s, HttpState::Failed(_))))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state,
        HttpState::Failed(HttpError::RetryAfter {
            status: 503,
            delay: Duration::from_secs(60)
        })
    );
    app.shutdown().await.unwrap();
    server.close().await;
}

fn reply(mut stream: SendResponse<Bytes>, length: usize) -> SendStream<Bytes> {
    let response = Response::builder()
        .header("content-length", length)
        .header("etag", "\"h2\"")
        .body(())
        .unwrap();
    stream.send_response(response, false).unwrap()
}

async fn capacity(stream: &mut SendStream<Bytes>) -> usize {
    timeout(TIME, poll_fn(|cx| stream.poll_capacity(cx)))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn hold_first(f: &Fixture, id: TaskId, stream: &mut SendStream<Bytes>) {
    let scope = Scope::Task(id, Down);
    let bw = f.h.bandwidth();
    stream.reserve_capacity(8);
    assert_eq!(capacity(stream).await, 4);
    // 先让半块正文真正通过限速器，以服务端收到的流控更新作为同步点。
    // 仅观察窗口字节数可能落在申请与最终准入复核之间，此时禁用会阻止整个请求。
    stream.send_data(Bytes::from_static(b"ab"), false).unwrap();
    assert_eq!(capacity(stream).await, 4);
    assert_eq!(bw.usage(scope).transferred, 2);
    bw.set_limit(scope, Limit::Blocked);
    stream
        .send_data(Bytes::from_static(b"cdef"), false)
        .unwrap();
    timeout(TIME, async {
        while bw.waiting(scope) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stream.capacity(), 0);
    assert_eq!(bw.usage(scope).transferred, 2);
}

#[tokio::test]
async fn window_credit_is_returned_only_after_shared_tokens_are_spent() {
    let f = Fixture::new().await;
    let mut server = Server::open().await;
    let c = trusted();
    let url = format!("{}/credit", server.base);
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (_, response) = server.next().await;
    let mut stream = reply(response, 8);
    hold_first(&f, id, &mut stream).await;
    assert_eq!(f.bytes(), b"ab");
    assert_eq!(f.h.snapshot(id).await.unwrap().task.recoverable, 0);
    f.h.bandwidth()
        .set_limit(Scope::Task(id, Down), Limit::Unlimited);
    assert_eq!(capacity(&mut stream).await, 2);
    stream.send_data(Bytes::from_static(b"gh"), true).unwrap();
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefgh");
    assert_eq!(f.h.bandwidth().usage(Scope::Combined).transferred, 8);
    server.close().await;
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_task_owns_its_connection_and_one_pause_leaves_the_other_live() {
    let f = Fixture::new().await;
    let mut server = Server::open().await;
    let c = trusted();
    let a = format!("{}/a", server.base);
    let b = format!("{}/b", server.base);
    let first = f.add(&c, &a).await;
    let second = f.add(&c, &b).await;
    let first_job = run_job(&f, &c, first, &a);
    let (req, reply_a) = server.next().await;
    assert_eq!(req.uri().path(), "/a");
    let mut stream = reply(reply_a, 8);
    hold_first(&f, first, &mut stream).await;
    let second_job = run_job(&f, &c, second, &b);
    let (req, reply_b) = server.next().await;
    assert_eq!(req.uri().path(), "/b");
    let usage = f.h.network().usage();
    assert_eq!((usage.connected, usage.streams), (2, 2));
    let mut other = reply(reply_b, 8);
    other.send_data(Bytes::from_static(b"1234"), false).unwrap();
    timeout(TIME, async {
        while f.h.bandwidth().usage(Scope::Task(second, Down)).transferred != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(stream.capacity(), 0);
    let op =
        f.h.submit(Command::Pause(Target::Task(first)))
            .await
            .unwrap();
    timeout(TIME, op.wait()).await.unwrap().unwrap();
    assert_eq!(first_job.await.unwrap(), Err(HttpError::Cancelled));
    // 独占连接被释放，可表现为流复位或直接断连。
    let reset = timeout(TIME, poll_fn(|cx| stream.poll_reset(cx)))
        .await
        .unwrap();
    if let Ok(reason) = reset {
        assert_eq!(reason, h2::Reason::CANCEL);
    }
    let usage = f.h.network().usage();
    assert_eq!((usage.connected, usage.streams), (1, 1));
    other.send_data(Bytes::from_static(b"5678"), true).unwrap();
    second_job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"ab");
    // 取消前写盘并提交实际已接收的两个字节，剩余未获令牌的正文不进入断点。
    assert_eq!(f.h.snapshot(first).await.unwrap().task.recoverable, 2);
    assert_eq!(
        fs::read(f.h.http_output(second).await.unwrap()).unwrap(),
        b"12345678"
    );
    assert_eq!(f.h.bandwidth().waiting(Scope::Combined), 0);
    server.close().await;
    f.close().await;
}

fn segment(mut stream: SendResponse<Bytes>, start: usize, total: usize, bytes: &'static [u8]) {
    let end = start + bytes.len() - 1;
    let response = Response::builder()
        .status(206)
        .header("content-length", bytes.len())
        .header("content-range", format!("bytes {start}-{end}/{total}"))
        .header("etag", "\"v1\"")
        .body(())
        .unwrap();
    stream
        .send_response(response, false)
        .unwrap()
        .send_data(Bytes::from_static(bytes), true)
        .unwrap();
}

#[tokio::test]
async fn next_range_uses_a_new_connection_and_accepts_a_short_tail() {
    let f = Fixture::new().await;
    let mut server = Server::open().await;
    let c = trusted().with_parallelism(2.try_into().unwrap());
    let url = format!("{}/test?q=1", server.base);
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (req, s) = server.next().await;
    assert_eq!(req.headers()["range"], "bytes=0-3");
    assert_eq!(req.uri().query(), Some("q=1"));
    assert!(!req.headers().contains_key("if-range"));
    segment(s, 0, 7, b"abcd");
    let (tail, response) = server.next().await;
    assert_eq!(tail.headers()["range"], "bytes=4-6");
    assert_eq!(tail.headers()["if-range"], "\"v1\"");
    segment(response, 4, 7, b"efg");
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefg");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 7);
    server.close().await;
    f.close().await;
}

#[tokio::test]
async fn redirect_and_retry_each_open_a_new_tls_connection() {
    let f = Fixture::new().await;
    let mut server = Server::open().await;
    let c = trusted();
    let url = format!("{}/start", server.base);
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (req, mut redirect) = server.next().await;
    assert_eq!(req.uri().path(), "/start");
    redirect
        .send_response(
            Response::builder()
                .status(302)
                .header("location", "/next")
                .body(())
                .unwrap(),
            true,
        )
        .unwrap();
    let (req, mut reject) = server.next().await;
    assert_eq!(req.uri().path(), "/next");
    reject
        .send_response(Response::builder().status(503).body(()).unwrap(), true)
        .unwrap();
    assert_eq!(job.await.unwrap(), Err(HttpError::Status(503)));
    let retry = run_job(&f, &c, id, &url);
    let (req, response) = server.next().await;
    assert_eq!(req.uri().path(), "/start");
    reply(response, 3)
        .send_data(Bytes::from_static(b"yes"), true)
        .unwrap();
    retry.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"yes");
    server.close().await;
    f.close().await;
}

#[tokio::test]
async fn four_parallel_pieces_use_independent_connections_and_leave_another_task_live() {
    const SIZE: usize = 16 * 1024;
    const PIECE: usize = 1024 * 1024;
    const TOTAL: usize = PIECE * 4;
    const DATA: &[u8] = &[7; PIECE];
    let dir = tempfile::tempdir().unwrap();
    let mut caps = limits();
    caps.per_task = 4;
    // 即便网络层允许多个流，HTTP 也必须为每片独立建连。
    caps.streams_per_connection = 8;
    let (h, w) = common::open(
        &dir,
        caps,
        WindowConfig {
            requests: 8,
            task_requests: 4,
            bytes: SIZE * 8,
            disk_jobs: 8,
            disk_high: SIZE * 8,
            disk_low: SIZE * 4,
        },
    )
    .await;
    let f = Fixture { dir, h, w };
    let mut server = Server::open().await;
    let mut cfg = config();
    cfg.block_size = SIZE.try_into().unwrap();
    let c = Client::with_trusted_roots(cfg, vec![CERT.to_vec()]).unwrap();
    let parallel = c.clone().with_parallelism(4.try_into().unwrap());
    let one = format!("{}/large", server.base);
    let first = f.add(&parallel, &one).await;
    let large = run_job(&f, &parallel, first, &one);
    let (_, response) = server.next().await;
    segment(response, 0, TOTAL, &DATA[..SIZE]);
    let mut active = Vec::new();
    for _ in 0..4 {
        let (req, response) = server.next().await;
        let (start, end) = req.headers()["range"]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        assert_eq!(req.headers()["if-range"], "\"v1\"");
        active.push((
            start.parse::<usize>().unwrap(),
            end.parse::<usize>().unwrap() + 1,
            response,
        ));
    }
    let scope = Scope::Task(first, Down);
    let bw = f.h.bandwidth();
    bw.set_limit(scope, Limit::Blocked);
    active.sort_by_key(|(start, _, _)| *start);
    for (index, (start, end, response)) in active.into_iter().enumerate() {
        assert_eq!(start, (index * PIECE).max(SIZE));
        assert_eq!(end, (index + 1) * PIECE);
        segment(response, start, TOTAL, &DATA[..end - start]);
    }
    let two = format!("{}/small", server.base);
    let second = f.add(&c, &two).await;
    let small = run_job(&f, &c, second, &two);
    let (_, response) = server.next().await;
    let usage = f.h.network().usage();
    assert_eq!((usage.connected, usage.streams), (5, 5));
    reply(response, SIZE)
        .send_data(Bytes::from_static(&DATA[..SIZE]), true)
        .unwrap();
    small.await.unwrap().unwrap();
    assert_eq!(
        fs::read(f.h.http_output(second).await.unwrap()).unwrap(),
        &DATA[..SIZE]
    );
    assert_eq!(bw.usage(scope).transferred, SIZE as u128);
    let written = f.bytes();
    assert_eq!(written.len(), SIZE);
    assert!(written.iter().all(|&b| b == 7));
    bw.set_limit(scope, Limit::Unlimited);
    large.await.unwrap().unwrap();
    let written = f.bytes();
    assert_eq!(written.len(), TOTAL);
    assert!(written.iter().all(|&b| b == 7));
    server.close().await;
    f.close().await;
}
