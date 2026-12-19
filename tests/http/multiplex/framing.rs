//! 真实 TLS 与 h2。尾部元数据不能在接收正文后重定义已检查的表示。
use super::*;
use http::{HeaderMap, HeaderValue};

async fn exchange(send: impl FnOnce(SendResponse<Bytes>)) -> (Result<(), HttpError>, Vec<u8>) {
    let f = Fixture::new().await;
    let mut server = Server::open().await;
    let c = trusted();
    let url = format!("{}/framing", server.base);
    let id = f.add(&c, &url).await;
    let job = run_job(&f, &c, id, &url);
    let (_, response) = server.next().await;
    send(response);
    let result = timeout(TIME, job).await.unwrap().unwrap();
    let state = f.h.snapshot(id).await.unwrap().task;
    assert_eq!(state.download == Download::Completed, result.is_ok());
    if result.is_err() {
        assert_eq!(state.recoverable, 0);
    }
    let bytes = f.bytes();
    assert_eq!(f.h.bandwidth().usage(Scope::Combined).held, 0);
    server.close().await;
    f.close().await;
    (result, bytes)
}

fn trailing(response: SendResponse<Bytes>, key: &'static str, value: &'static str) {
    let mut stream = reply(response, 3);
    stream.send_data(Bytes::from_static(b"abc"), false).unwrap();
    let mut fields = HeaderMap::new();
    fields.insert(key, HeaderValue::from_static(value));
    stream.send_trailers(fields).unwrap();
}

#[tokio::test]
async fn valid_custom_trailer_preserves_payload_and_allows_completion() {
    let (r, bytes) = exchange(|response| trailing(response, "x-meta", "accepted")).await;
    assert_eq!(r, Ok(()));
    assert_eq!(bytes, b"abc");
}

#[tokio::test]
async fn trailers_cannot_change_the_validator_encoding_or_range() {
    for (key, value) in [
        ("etag", "\"other\""),
        ("content-range", "bytes 1-3/9"),
        ("content-encoding", "gzip"),
    ] {
        let (r, _) = exchange(|response| trailing(response, key, value)).await;
        assert_eq!(r, Err(HttpError::Header), "{key}");
    }
}

#[tokio::test]
async fn repeated_etag_is_rejected_even_with_identical_values() {
    let (r, bytes) = exchange(|mut response| {
        let head = Response::builder()
            .header("etag", "\"same\"")
            .header("etag", "\"same\"")
            .body(())
            .unwrap();
        response.send_response(head, true).unwrap();
    })
    .await;
    assert_eq!(r, Err(HttpError::Header));
    assert!(bytes.is_empty());
}

#[tokio::test]
async fn empty_nonterminal_data_frame_is_not_eof() {
    let (r, bytes) = exchange(|response| {
        let mut stream = reply(response, 4);
        stream.send_data(Bytes::new(), false).unwrap();
        stream.send_data(Bytes::from_static(b"ab"), false).unwrap();
        stream.send_data(Bytes::new(), false).unwrap();
        stream.send_data(Bytes::from_static(b"cd"), true).unwrap();
    })
    .await;
    assert_eq!(r, Ok(()));
    assert_eq!(bytes, b"abcd");
}

#[tokio::test]
async fn successful_empty_response_finishes_without_a_body_window() {
    let (r, bytes) = exchange(|mut response| {
        let head = Response::builder()
            .header("content-length", 0)
            .body(())
            .unwrap();
        response.send_response(head, true).unwrap();
    })
    .await;
    assert_eq!(r, Ok(()));
    assert!(bytes.is_empty());
}
