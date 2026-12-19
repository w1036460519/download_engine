use super::*;
use download_kernel::{
    Limit,
    network::{NetworkError, Proxy},
};

#[tokio::test]
async fn relative_redirect_informational_head_and_chunked_trailer_use_exact_payload_budget() {
    let (url,job)=server(vec![
        "HTTP/1.1 302 Found\r\nLocation: ../final?x=1#skip\r\nContent-Length: 4\r\n\r\nskip",
        "HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2;x=y\r\nab\r\n5\r\ncdefg\r\n0\r\nX-Trailer: value\r\n\r\n",
    ]).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    c.run(&f.h, id, &url, DISK, Instant::now() + TIME)
        .await
        .unwrap();
    let requests = job.await.unwrap();
    assert!(requests[1].starts_with("GET /final?x=1 HTTP/1.1\r\n"));
    assert_eq!(f.bytes(), b"abcdefg");
    assert_eq!(f.h.bandwidth().usage(Scope::Direction(Down)).transferred, 7);
    let f = Fixture::open(f.close().await).await;
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(
        (state.selected_size, state.download),
        (Some(7), Download::Completed)
    );
    f.close().await;
}

#[tokio::test]
async fn zero_fixed_and_eof_delimited_streams_finish_without_an_artificial_tail() {
    for (reply, expected) in [
        ("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", ""),
        ("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nabc", "abc"),
        ("HTTP/1.0 200 OK\r\n\r\nabcdefgh", "abcdefgh"),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "",
        ),
    ] {
        let f = Fixture::new().await;
        let (url, job) = server(vec![reply]).await;
        let c = client();
        let id = f.add(&c, &url).await;
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME)
            .await
            .unwrap();
        job.await.unwrap();
        assert_eq!(f.bytes(), expected.as_bytes());
        let t = f.h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (t.written, t.selected_size, t.download),
            (
                expected.len() as u64,
                Some(expected.len() as u64),
                Download::Completed
            )
        );
        f.close().await;
    }
}

#[tokio::test]
async fn incomplete_or_ambiguous_framing_never_commits_completion() {
    let f = Fixture::new().await;
    let cases = [
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\nabcd",
            HttpError::Header,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd",
            HttpError::Header,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 3\r\n\r\nbad",
            HttpError::Encoding,
        ),
        (
            "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\n\r\nabcd",
            HttpError::Range,
        ),
        (
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\noops",
            HttpError::Status(403),
        ),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nbad\r\n",
            HttpError::Header,
        ),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata\r\n",
            HttpError::Incomplete,
        ),
    ];
    let (url, job) = server(cases.iter().map(|(s, _)| *s).collect()).await;
    let c = client();
    let id = f.add(&c, &url).await;
    for (_, expected) in cases {
        assert_eq!(
            c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
            Err(expected)
        );
        let task = f.h.snapshot(id).await.unwrap().task;
        assert_ne!(task.download, Download::Completed);
        assert_eq!(task.recoverable, 0);
    }
    assert_eq!(f.bytes(), b"data");
    job.await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn redirects_recheck_policy_reject_credentials_and_bound_loops() {
    let (url, job) = server(vec![
        "HTTP/1.1 301 Moved\r\nLocation: https://blocked.invalid/private\r\n\r\n",
        "HTTP/1.1 307 Temporary\r\nLocation: http://user:pass@127.0.0.1/\r\n\r\n",
        "HTTP/1.1 308 Permanent\r\nLocation: #loop\r\n\r\n",
        "HTTP/1.1 303 See Other\r\nLocation: /another\r\n\r\n",
    ])
    .await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    for expected in [HttpError::Policy, HttpError::Address, HttpError::Redirect] {
        assert_eq!(
            c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
            Err(expected)
        );
    }
    let c = Client::new(HttpConfig {
        max_redirects: 0,
        ..config()
    })
    .unwrap();
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Redirect)
    );
    job.await.unwrap();
    assert!(f.bytes().is_empty());
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        4
    );
    f.close().await;
}

#[tokio::test]
async fn tls_redirect_to_cleartext_is_rejected_before_connecting() {
    let (listener, addr) = listen().await;
    let tls = acceptor();
    let job = tokio::spawn(async move {
        let s = tls
            .accept(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        exchange(
            s,
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/\r\n\r\n",
        )
        .await
    });
    let f = Fixture::new().await;
    let url = format!("https://{addr}/secure");
    let c = Client::with_trusted_roots(config(), vec![CERT.to_vec()]).unwrap();
    let id = f.add(&c, &url).await;
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Policy)
    );
    job.await.unwrap();
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        1
    );
    f.close().await;
}

#[tokio::test]
async fn blocked_budget_and_mandatory_proxy_never_start_direct_request() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/data");
    let c = client();
    let id = f.add(&c, &url).await;
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Task(id, Down), Limit::Blocked);
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Kernel(Error::Blocked))
    );
    bw.set_limit(Scope::Task(id, Down), Limit::Unlimited);
    f.h.network()
        .configure(
            limits(),
            Policy {
                proxy: Some(Proxy {
                    address: addr,
                    profile: 3,
                }),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Network(NetworkError::Policy))
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
    f.close().await;
}

#[tokio::test]
async fn header_wait_has_no_download_slot_and_remove_interrupts_it() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/headers");
    let c = client();
    let id = f.add(&c, &url).await;
    let h = f.h.clone();
    let job = tokio::spawn(async move { c.run(&h, id, &url, DISK, Instant::now() + TIME).await });
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    exchange(&mut socket, "").await;
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    let remove = f.h.submit(Command::Remove(id)).await.unwrap();
    timeout(TIME, remove.wait()).await.unwrap().unwrap();
    assert_eq!(job.await.unwrap(), Err(HttpError::Cancelled));
    assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
    assert!(f.h.task_ids().await.unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn global_limit_changes_gate_an_already_open_http_stream() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/limited");
    let c = client();
    let id = f.add(&c, &url).await;
    let h = f.h.clone();
    let job = tokio::spawn(async move { c.run(&h, id, &url, DISK, Instant::now() + TIME).await });
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    exchange(
        &mut socket,
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
    )
    .await;
    timeout(TIME, async {
        while f.h.active().await.unwrap().downloads != 1 || f.h.window_usage().bytes != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Direction(Down), Limit::Blocked);
    socket.write_all(b"4\r\ndata\r\n0\r\n\r\n").await.unwrap();
    // 第二条控制消息表示分块头已到达，正文仍须取得全局令牌。
    timeout(TIME, async {
        while bw.control_usage(Down).messages.transferred < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 0);
    assert_eq!(f.h.snapshot(id).await.unwrap().task.written, 0);
    assert!(f.bytes().is_empty());
    bw.set_limit(Scope::Direction(Down), Limit::Unlimited);
    timeout(TIME, job).await.unwrap().unwrap().unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 4);
    assert_eq!(f.bytes(), b"data");
    f.close().await;
}

#[tokio::test]
async fn certificate_for_loopback_ip_does_not_authenticate_localhost_name() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("https://localhost:{}/secure", addr.port());
    let tls = acceptor();
    let server = tokio::spawn(async move {
        assert!(
            tls.accept(listener.accept().await.unwrap().0)
                .await
                .is_err()
        );
    });
    let c = Client::with_trusted_roots(
        HttpConfig {
            policy: Arc::new(|url, addr| {
                url.host_str() == Some("localhost")
                    && addr.is_none_or(|a| a.ip() == std::net::Ipv4Addr::LOCALHOST)
            }),
            ..config()
        },
        vec![CERT.to_vec()],
    )
    .unwrap();
    let id = f.add(&c, &url).await;
    assert_eq!(
        c.run(&f.h, id, &url, DISK, Instant::now() + TIME).await,
        Err(HttpError::Network(NetworkError::Failed(
            download_kernel::network::Failure::Credentials
        )))
    );
    timeout(TIME, server).await.unwrap().unwrap();
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    f.close().await;
}

#[tokio::test]
async fn body_deadline_interrupts_a_stalled_peer_and_releases_all_permits() {
    let f = Fixture::new().await;
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/silent");
    let c = client();
    let id = f.add(&c, &url).await;
    let h = f.h.clone();
    let job = tokio::spawn(async move { c.run(&h, id, &url, DISK, Instant::now() + TIME).await });
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    exchange(&mut socket, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n").await;
    timeout(TIME, async {
        while f.h.active().await.unwrap().downloads != 1 || f.h.window_usage().bytes != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(TIME).await;
    assert_eq!(job.await.unwrap(), Err(HttpError::Timeout));
    tokio::time::resume();
    assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
    assert!(f.bytes().is_empty());
    f.close().await;
}

#[tokio::test]
async fn saturated_disk_prevents_get_until_the_first_window_is_available() {
    let f = Fixture::new().await;
    let c = client();
    let (listener, addr) = listen().await;
    let url = format!("http://{addr}/queued");
    let busy = c
        .add(&f.h, &url, f.dir.path().join("busy"), false)
        .await
        .unwrap();
    let lease = f.h.download_ready(busy).await.unwrap();
    let full = lease
        .try_reserve(DISK, 0..64, Instant::now() + TIME)
        .unwrap();
    let id = f.add(&c, &url).await;
    let h = f.h.clone();
    let job = tokio::spawn(async move { c.run(&h, id, &url, DISK, Instant::now() + TIME).await });
    let (mut socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    timeout(TIME, async {
        while f.h.window_usage().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.active().await.unwrap().downloads, 1);
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        0
    );
    assert_eq!(
        socket.try_read(&mut [0; 1]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(full);
    drop(lease);
    let get = timeout(TIME, exchange(&mut socket, "")).await.unwrap();
    assert!(get.starts_with("GET /queued HTTP/1.1"));
    assert_eq!(f.h.window_usage().bytes, 4);
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata")
        .await
        .unwrap();
    timeout(TIME, job).await.unwrap().unwrap().unwrap();
    assert_eq!(f.bytes(), b"data");
    f.close().await;
}
