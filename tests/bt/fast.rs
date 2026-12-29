//! 手写 BEP 6 对端，逐帧检查连接内授权、拒绝和 Choke 的边界。
use super::*;

async fn connect(task: &Task) -> (TcpStream, Job) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let t = task.clone();
    let job = tokio::spawn(async move { t.connect(addr, config(), Instant::now() + TIME).await });
    let (mut s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let mut hello = [0; 68];
    s.read_exact(&mut hello).await.unwrap();
    let hash = task.torrent().info_hash();
    assert_eq!(hello.as_slice(), advertised(hash, OUR));
    // Fast 独立于 BEP 10。
    let mut remote = handshake(hash, THEIR);
    remote[27] = 4;
    s.write_all(&remote).await.unwrap();
    assert_eq!(read(&mut s).await, [15]);
    (s, job)
}

#[tokio::test]
async fn reject_removes_only_the_fast_grant_and_unchoke_restores_normal_scope() {
    let f = Fixture::new().await;
    let task = f.task(b"abcdefgh", 4).await;
    let (mut s, j) = connect(&task).await;
    send(&mut s, &[14]).await;
    assert_eq!(read(&mut s).await, [2]);
    send(&mut s, &[13, 0, 0, 0, 0]).await;
    send(&mut s, &[17, 255, 255, 255, 255]).await;
    expect_quiet(&s).await;
    for _ in 0..2 {
        send(&mut s, &[17, 0, 0, 0, 1]).await;
    }
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &request(16, 1, 0, 4)).await;
    expect_quiet(&s).await;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &[0]).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    expect_quiet(&s).await;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    send(&mut s, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    j.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcdefgh");
    f.close().await;
}

#[tokio::test]
async fn grant_is_not_availability_and_choked_upload_is_rejected() {
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    let (mut s, j) = connect(&task).await;
    send(&mut s, &[15]).await;
    send(&mut s, &[17, 0, 0, 0, 0]).await;
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, request(16, 0, 0, 4));
    expect_quiet(&s).await;
    send(&mut s, &[4, 0, 0, 0, 0]).await;
    assert_eq!(read(&mut s).await, [2]);
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    j.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn two_fast_peers_claim_distinct_blocks_while_choked() {
    let f = Fixture::new().await;
    let data = vec![7; 32768];
    let task = f.task(&data, 32768).await;
    let (mut a, ja) = connect(&task).await;
    let (mut b, jb) = connect(&task).await;
    for (n, s) in [&mut a, &mut b].into_iter().enumerate() {
        send(s, &[17, 0, 0, 0, 0]).await;
        send(s, &[5, 128]).await;
        assert_eq!(read(s).await, [2]);
        assert_eq!(read(s).await, request(6, 0, n as u32 * 16384, 16384));
    }
    send(&mut a, &piece(0, 0, &data[..16384])).await;
    expect_quiet(&a).await;
    send(&mut b, &piece(0, 16384, &data[16384..])).await;
    for s in [&mut a, &mut b] {
        assert_eq!(read(s).await, [4, 0, 0, 0, 0]);
        assert_eq!(read(s).await, [3]);
    }
    drop((a, b));
    ja.await.unwrap().unwrap();
    jb.await.unwrap().unwrap();
    f.close().await;
}
#[tokio::test]
async fn unnegotiated_fast_message_is_a_protocol_error() {
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    let (mut s, j) = outbound(&task).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[17, 0, 0, 0, 0]).await;
    assert_eq!(j.await.unwrap(), Err(BtError::Wire));
    f.close().await;
}

#[tokio::test]
async fn fast_cancel_queued_upload_has_one_reject_and_preserves_the_stream() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, j) = connect(&t).await;
    send(&mut s, &[14]).await;
    assert_eq!(read(&mut s).await, [2]);
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    let slot = f.h.upload_ready(t.id(), 0..4).await.unwrap();
    send(&mut s, &request(6, 0, 0, 4)).await;
    send(&mut s, &request(8, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, request(16, 0, 0, 4));
    drop(slot);
    send(&mut s, &request(6, 0, 1, 1)).await;
    assert_eq!(read(&mut s).await, piece(0, 1, b"b"));
    drop(s);
    j.await.unwrap().unwrap();
    f.close().await;
}
#[tokio::test]
async fn fast_inbound_have_all_and_reconnect_without_previous_grant() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let (mut s, j) = connect(&t).await;
    send(&mut s, &[15]).await;
    send(&mut s, &[17, 0, 0, 0, 0]).await;
    send(&mut s, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut s).await, request(16, 0, 0, 4));
    drop(s);
    j.await.unwrap().unwrap();
    let (mut s, j) = connect(&t).await;
    send(&mut s, &[14]).await;
    assert_eq!(read(&mut s).await, [2]);
    expect_quiet(&s).await;
    send(&mut s, &[1]).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    j.await.unwrap().unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peer = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    let (stream, _) = l.accept().await.unwrap();
    let hash = t.torrent().info_hash();
    let job = tokio::spawn(async move { t.accept(stream, config(), Instant::now() + TIME).await });
    let mut hello = handshake(hash, THEIR);
    hello[27] = 4;
    peer.write_all(&hello).await.unwrap();
    let mut reply = [0; 68];
    peer.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply[27] & 4, 4);
    assert_eq!(read(&mut peer).await, [14]);
    drop(peer);
    job.await.unwrap().unwrap();
    f.close().await;
}
