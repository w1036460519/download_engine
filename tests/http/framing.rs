//! 失败不得发布完成状态或可恢复进度，同一任务随后应能重新下载。
use super::*;

async fn rejected(responses: &[&'static str], error: HttpError) {
    let mut replies = responses.to_vec();
    replies.push("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    let (url, job) = server(replies).await;
    let f = Fixture::new().await;
    let c = client();
    let id = f.add(&c, &url).await;
    for response in responses {
        assert_eq!(
            run_job(&f, &c, id, &url).await.unwrap(),
            Err(error),
            "{response:?}"
        );
        let state = f.h.snapshot(id).await.unwrap().task;
        assert_ne!(state.download, Download::Completed);
        assert_eq!(state.recoverable, 0);
        assert_eq!(f.h.window_usage().bytes, 0);
        assert_eq!(f.h.network().usage().occupied, 0);
    }
    run_job(&f, &c, id, &url).await.unwrap().unwrap();
    assert_eq!(f.bytes(), b"ok");
    assert_eq!(job.await.unwrap().len(), responses.len() + 1);
    f.close().await;
}

#[tokio::test]
async fn chunked_trailers_cannot_redefine_body_or_representation() {
    rejected(&[
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nETag: \"other\"\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\ncontent-Length: 2\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nContent-Range: bytes 1-3/9\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nTransfer-Encoding: chunked\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nContent-Encoding: gzip\r\n\r\n"
    ],HttpError::Header).await;
}

#[tokio::test]
async fn chunk_delimiters_invalid_sizes_and_malformed_trailers_are_rejected() {
    rejected(
        &[
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na!\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1z\r\na\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nno colon\r\n\r\n",
        ],
        HttpError::Header,
    )
    .await;
}

#[tokio::test]
async fn protocol_upgrade_or_excessive_early_hints_never_enter_the_file() {
    rejected(
        &[
            "HTTP/1.1 101 Switching Protocols\r\n\r\n",
            concat!(
                "HTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\n",
                "HTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\n",
                "HTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\nHTTP/1.1 103 Hints\r\n\r\n",
                "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na"
            ),
        ],
        HttpError::Header,
    )
    .await;
}

#[tokio::test]
async fn decimal_length_must_be_unsigned_bounded_and_use_crlf() {
    rejected(
        &[
            "HTTP/1.1 200 OK\nContent-Length: 1\n\na",
            "HTTP/1.1 200 OK\r\nContent-Length: +1\r\n\r\na",
            "HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551616\r\n\r\na",
            "HTTP/1.1 200 OK\r\nContent-Length:\r\n\r\na",
            "HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        ],
        HttpError::Header,
    )
    .await;
}

#[tokio::test]
async fn chained_transfer_codings_are_not_saved_as_a_plain_file() {
    rejected(
        &[
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: compress\r\n\r\nabc",
        ],
        HttpError::Encoding,
    )
    .await;
}
