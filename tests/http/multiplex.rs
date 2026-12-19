//! 对端仅接受一条 TLS 连接。通过服务端流编号、发送额度和复位帧验证隔离。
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
    streams: mpsc::Receiver<Incoming>, // 所有请求从同一条连接到达
    job: JoinHandle<()>,               // 等待连接驱动关闭
}

impl Server {
    async fn open() -> Self {
        let (listener, addr) = listen().await;
        let (tx, streams) = mpsc::channel(8);
        let tls = tls_server(vec![b"h2".to_vec()]);
        let job = tokio::spawn(async move {
            let stream = tls
                .accept(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            assert_eq!(stream.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
            let mut connection = h2::server::handshake(stream).await.unwrap();
            while let Some(Ok(incoming)) = connection.accept().await {
                if tx.send(incoming).await.is_err() {
                    break;
                }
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
    assert!(f.bytes().is_empty());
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
async fn cancelling_initial_task_resets_only_its_stream_and_keeps_the_other_live() {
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
    assert_eq!((usage.connected, usage.streams), (1, 2));
    let mut other = reply(reply_b, 8);
    other.send_data(Bytes::from_static(b"1234"), false).unwrap();
    timeout(TIME, async {
        while f.h.snapshot(second).await.unwrap().task.recoverable != 4 {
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
    let reason = timeout(TIME, poll_fn(|cx| stream.poll_reset(cx)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reason, h2::Reason::CANCEL);
    let usage = f.h.network().usage();
    assert_eq!((usage.connected, usage.streams), (1, 1));
    other.send_data(Bytes::from_static(b"5678"), true).unwrap();
    second_job.await.unwrap().unwrap();
    assert!(f.bytes().is_empty());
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
async fn parallel_ranges_reuse_one_negotiated_connection_and_accept_a_short_tail() {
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
    segment(s, 0, 11, b"abcd");
    let mut pair = [server.next().await, server.next().await];
    pair.sort_by_key(|(r, _)| r.headers()["range"].as_bytes()[6]);
    let [(a, x), (b, y)] = pair;
    assert_eq!(a.headers()["range"], "bytes=4-7");
    assert_eq!(b.headers()["range"], "bytes=8-10");
    for req in [a, b] {
        assert_eq!(req.headers()["if-range"], "\"v1\"");
    }
    assert_eq!(f.h.network().usage().connected, 1);
    segment(y, 8, 11, b"ijk");
    segment(x, 4, 11, b"efgh");
    job.await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"abcdefghijk");
    assert_eq!(
        f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
        11
    );
    server.close().await;
    f.close().await;
}

#[tokio::test]
async fn four_blocked_streams_cannot_starve_a_fifth_on_the_same_connection() {
    const SIZE: usize = 16 * 1024;
    const DATA: &[u8] = &[7; SIZE];
    let dir = tempfile::tempdir().unwrap();
    let mut caps = limits();
    caps.streams_per_connection = 5;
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
    segment(response, 0, SIZE * 5, DATA);
    let mut active = Vec::new();
    for _ in 0..4 {
        let (req, response) = server.next().await;
        let (start, _) = req.headers()["range"]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        active.push((start.parse::<usize>().unwrap(), response));
    }
    let scope = Scope::Task(first, Down);
    let bw = f.h.bandwidth();
    bw.set_limit(scope, Limit::Blocked);
    for (start, response) in active {
        segment(response, start, SIZE * 5, DATA);
    }
    timeout(TIME, async {
        while bw.waiting(scope) < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let two = format!("{}/small", server.base);
    let second = f.add(&c, &two).await;
    let small = run_job(&f, &c, second, &two);
    let (_, response) = server.next().await;
    let usage = f.h.network().usage();
    assert_eq!((usage.connected, usage.streams), (1, 5));
    reply(response, SIZE)
        .send_data(Bytes::from_static(DATA), true)
        .unwrap();
    small.await.unwrap().unwrap();
    assert_eq!(
        fs::read(f.h.http_output(second).await.unwrap()).unwrap(),
        DATA
    );
    assert_eq!(bw.usage(scope).transferred, SIZE as u128);
    assert_eq!(f.bytes(), DATA);
    bw.set_limit(scope, Limit::Unlimited);
    large.await.unwrap().unwrap();
    assert_eq!(f.bytes(), DATA.repeat(5));
    server.close().await;
    f.close().await;
}
