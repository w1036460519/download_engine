use super::*;
use crate::{Endpoint, Listener, serve};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, DuplexStream, duplex};

fn endpoint() -> (watch::Sender<()>, Endpoint) {
    let (tx, rx) = watch::channel(());
    let endpoint = Endpoint {
        authority: "127.0.0.1:1234".into(),
        authorization: "Bearer secret".into(),
        handler: Arc::new(|_, _, _| b"ordinary".to_vec()),
        events: Some(Events::new(rx)),
    };
    (tx, endpoint)
}

const REQUEST: &[u8] = b"GET /v1/tasks/events HTTP/1.1\r\nHost: 127.0.0.1:1234\r\n\
    Authorization: Bearer secret\r\n\r\n";

async fn expect(stream: &mut DuplexStream, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    timeout(Duration::from_secs(1), stream.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, expected);
}

#[tokio::test(start_paused = true)]
async fn ready_covers_prior_changes_then_watch_coalesces_and_idle_comments_do_not_refresh() {
    let (tx, endpoint) = endpoint();
    tx.send(()).unwrap();
    let (mut client, server) = duplex(512);
    let (result, ()) = tokio::join!(serve(server, &endpoint), async {
        client.write_all(REQUEST).await.unwrap();
        expect(&mut client, READY).await;
        tokio::time::advance(KEEP_ALIVE).await;
        expect(&mut client, b": keep-alive\n\n").await;
        tx.send(()).unwrap();
        tx.send(()).unwrap();
        expect(&mut client, b"data: changed\n\n").await;
        tokio::time::advance(KEEP_ALIVE).await;
        expect(&mut client, COMMENT).await;
        drop(tx);
        let mut tail = Vec::new();
        client.read_to_end(&mut tail).await.unwrap();
        assert!(tail.is_empty());
    });
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn disconnect_and_slow_consumer_release_subscription_without_waiting_for_an_event() {
    let (tx, endpoint) = endpoint();
    for slow in [false, true] {
        let (mut client, server) = duplex(READY.len());
        client.write_all(REQUEST).await.unwrap();
        let result = if slow {
            // ready 填满响应缓冲；下一帧写不进去，不能一直占用连接。
            let (result, ()) = tokio::join!(biased; serve(server, &endpoint), async {
                tx.send(()).unwrap();
            });
            result
        } else {
            let before = tokio::time::Instant::now();
            let (result, ()) = tokio::join!(serve(server, &endpoint), async {
                expect(&mut client, READY).await;
                drop(client);
            });
            assert!(before.elapsed() < KEEP_ALIVE);
            result
        };
        if slow {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        } else {
            result.unwrap();
        }
        assert_eq!(tx.receiver_count(), 1);
        assert_eq!(
            endpoint.events.as_ref().unwrap().slots.available_permits(),
            MAX_SUBSCRIBERS
        );
    }
}

#[tokio::test]
async fn only_an_authenticated_exact_get_can_subscribe() {
    let (_tx, endpoint) = endpoint();
    let request = std::str::from_utf8(REQUEST).unwrap();
    for (text, expected) in [
        (request.replace("secret", "wrong"), "401 Unauthorized"),
        (request.replace("1234", "1235"), "400 Bad Request"),
        (request.replace("/events", "/events?test"), "ordinary"),
        (
            request
                .replace("GET", "POST")
                .replace("Host:", "Content-Length: 0\r\nHost:"),
            "ordinary",
        ),
    ] {
        let (mut client, server) = duplex(512);
        client.write_all(text.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let mut reply = String::new();
        let (result, read) =
            tokio::join!(serve(server, &endpoint), client.read_to_string(&mut reply));
        result.unwrap();
        read.unwrap();
        assert!(reply.contains(expected), "{reply}");
        assert!(!reply.contains("text/event-stream"));
    }
}

#[test]
fn subscriptions_leave_capacity_for_management_and_stop_closes_every_stream() {
    use std::{
        io::{Read, Write},
        net::{Ipv4Addr, TcpStream},
    };
    let (tx, rx) = watch::channel(());
    let listener =
        Listener::start_with_events("secret".into(), |_, _, _| b"{}".to_vec(), rx).unwrap();
    let port = listener.port();
    let request = |path: &str| {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\
            Authorization: Bearer secret\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        stream
    };
    let mut subscribers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS {
        let mut stream = request("/v1/tasks/events");
        let mut ready = [0; READY.len()];
        stream.read_exact(&mut ready).unwrap();
        assert!(ready.starts_with(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"));
        assert!(ready.ends_with(b"\r\n\r\ndata: ready\n\n"));
        subscribers.push(stream);
    }
    let mut response = String::new();
    request("/v1/tasks/events")
        .read_to_string(&mut response)
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 503 "));
    response.clear();
    request("/v1/session")
        .read_to_string(&mut response)
        .unwrap();
    assert!(response.ends_with("{}"));
    tx.send(()).unwrap();
    for stream in &mut subscribers {
        let mut frame = [0; CHANGED.len()];
        stream.read_exact(&mut frame).unwrap();
        assert_eq!(frame, CHANGED);
    }
    drop(listener);
    assert_eq!(tx.receiver_count(), 0);
    for mut stream in subscribers {
        match stream.read(&mut [0]) {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            result => panic!("event stream did not close: {result:?}"),
        }
    }
}
