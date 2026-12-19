//! 对端必须正确回答所请求的方法才能进入路由表或成为有效响应。
use super::*;

fn incomplete(tid: &[u8]) -> Vec<u8> {
    dict(&[
        (b"r", dict(&[(b"id", bytes(&ID))])),
        (b"t", bytes(tid)),
        (b"y", bytes(b"r")),
    ])
}

async fn invalid_round(good_find: bool, error: bool) {
    let f = Fixture::new().await;
    let task = f.task(b"data", 4).await;
    let s = UdpSocket::bind(local()).await.unwrap();
    let client = node(&f, vec![addr(&s)], 6010).await;
    s.connect(client.local_addr()).await.unwrap();
    let mut session = client.session(&task, Swarm::V1).unwrap();
    let work = tokio::spawn(async move { session.next(Instant::now() + TIME).await });
    let first = read(&s).await;
    let tid = take(&first, b"1:t8:", 8);
    if good_find {
        s.send(&reply(tid, &ID, &[])).await.unwrap();
        let get = read(&s).await;
        s.send(&incomplete(take(&get, b"1:t8:", 8))).await.unwrap();
    } else if error {
        let failed = dict(&[
            (b"e", b"li203e3:bade".to_vec()),
            (b"t", bytes(tid)),
            (b"y", bytes(b"e")),
        ]);
        s.send(&failed).await.unwrap();
    } else {
        s.send(&incomplete(tid)).await.unwrap();
    }
    let r = timeout(Duration::from_secs(2), work)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.err(), Some(Failure::NoRoute));
    assert_eq!(client.contacts().unwrap().len(), usize::from(good_find));
    assert_eq!(
        f.h.network().usage().recent_dials,
        1 + usize::from(good_find)
    );
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn find_node_without_nodes_cannot_bootstrap_a_contact() {
    invalid_round(false, false).await;
}

#[tokio::test]
async fn get_peers_requires_nodes_or_values_but_keeps_the_confirmed_router() {
    invalid_round(true, false).await;
}

#[tokio::test]
async fn matching_krpc_error_finishes_without_waiting_for_timeout() {
    invalid_round(false, true).await;
}
