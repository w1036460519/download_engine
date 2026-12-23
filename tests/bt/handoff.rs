//! 多个回环 Peer 接力下载同一片。直接检查请求偏移，避免只看最终文件而漏掉重复下载。
use super::*;

const BLOCK: usize = 16 * 1024;

async fn connect(task: &Task) -> (TcpStream, Job) {
    let (mut peer, job) = outbound(task).await;
    start(&mut peer, 0x80, 0).await;
    (peer, job)
}

async fn expect_block(peer: &mut TcpStream, index: usize) {
    assert_eq!(
        read(peer).await,
        request(6, 0, (index * BLOCK) as u32, BLOCK as u32)
    );
}

async fn reply(peer: &mut TcpStream, index: usize, byte: u8) {
    send(peer, &piece(0, (index * BLOCK) as u32, &vec![byte; BLOCK])).await;
}

async fn disconnect(mut peer: TcpStream, job: Job) {
    peer.shutdown().await.unwrap();
    assert_eq!(
        job.await.unwrap(),
        Err(BtError::Io(io::ErrorKind::UnexpectedEof))
    );
}

async fn completed(f: &Fixture, mut peer: TcpStream, job: Job, expected: &[u8]) {
    assert_eq!(read(&mut peer).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut peer).await, [3]);
    drop(peer);
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), expected);
}

#[tokio::test]
async fn handoff_keeps_an_out_of_order_short_tail_but_restarts_the_partial_block() {
    let f = Fixture::new().await;
    let data = [vec![1; BLOCK], b"tail".to_vec()].concat();
    let task = f.task(&data, 2 * BLOCK).await;
    let (mut a, job) = connect(&task).await;
    expect_block(&mut a, 0).await;
    assert_eq!(read(&mut a).await, request(6, 0, BLOCK as u32, 4));
    send(&mut a, &piece(0, BLOCK as u32, b"tail")).await;
    // 先写完末块，再只发首块的一半。首块这部分即使已落盘，也不能交给下一位 Peer。
    let partial = piece(0, 0, &vec![9; BLOCK / 2]);
    a.write_u32((9 + BLOCK) as u32).await.unwrap();
    a.write_all(&partial).await.unwrap();
    disconnect(a, job).await;
    assert_eq!(f.h.window_usage().bytes, 0);
    assert!(f.h.units(task.id()).await.unwrap().is_empty());

    let (mut c, job) = connect(&task).await;
    expect_block(&mut c, 0).await;
    reply(&mut c, 0, 1).await;
    completed(&f, c, job, &data).await;
    f.close().await;
}

#[tokio::test]
async fn cross_file_handoff_replaces_short_blocks_from_multiple_peers() {
    let f = Fixture::new().await;
    let data = metainfo(
        "5:filesld6:lengthi2e4:pathl1:aeed6:lengthi3e4:pathl1:beed6:lengthi1e4:pathl1:ceee",
        b"XYabcZ",
        8,
    );
    let task = Torrent::parse(&data)
        .unwrap()
        .add(
            &f.h,
            vec![f.selected("a", 2), Entry::Skip(3), f.selected("c", 1)],
            false,
        )
        .await
        .unwrap();

    // A 的中间块错误，B 只写入尾块。三个请求都在同一段 16 KiB 内。
    let (mut a, job) = connect(&task).await;
    assert_eq!(read(&mut a).await, request(6, 0, 0, 2));
    assert_eq!(read(&mut a).await, request(6, 0, 2, 3));
    send(&mut a, &piece(0, 2, b"bad")).await;
    assert_eq!(read(&mut a).await, request(6, 0, 5, 1));
    disconnect(a, job).await;
    let (mut b, job) = connect(&task).await;
    assert_eq!(read(&mut b).await, request(6, 0, 0, 2));
    assert_eq!(read(&mut b).await, request(6, 0, 5, 1));
    send(&mut b, &piece(0, 5, b"Z")).await;
    disconnect(b, job).await;

    // C 先补齐首块，校验失败后仅补 A、B 的旧块。
    let (mut c, job) = connect(&task).await;
    assert_eq!(read(&mut c).await, request(6, 0, 0, 2));
    send(&mut c, &piece(0, 0, b"XY")).await;
    assert_eq!(read(&mut c).await, request(6, 0, 2, 3));
    assert_eq!(read(&mut c).await, request(6, 0, 5, 1));
    for name in ["a", "c"] {
        assert!(fs::read(f.dir.path().join(name)).unwrap().is_empty());
    }
    send(&mut c, &piece(0, 5, b"Z")).await;
    send(&mut c, &piece(0, 2, b"abc")).await;
    job.await.unwrap().unwrap();
    assert_eq!(fs::read(parts_path(&f, 0)).unwrap(), b"XYabcZ");
    assert_eq!(fs::read(f.dir.path().join("a")).unwrap(), b"XY");
    assert_eq!(fs::read(f.dir.path().join("c")).unwrap(), b"Z");
    assert!(!f.dir.path().join("b").exists());
    assert_eq!(f.h.snapshot(task.id()).await.unwrap().task.recoverable, 3);
    f.close().await;
}

#[tokio::test]
async fn failed_check_replaces_only_inherited_blocks_on_the_same_connection() {
    let f = Fixture::new().await;
    let data = [vec![1; BLOCK], vec![2; BLOCK]].concat();
    let task = f.task(&data, data.len()).await;
    let (mut a, job) = connect(&task).await;
    expect_block(&mut a, 0).await;
    expect_block(&mut a, 1).await;
    reply(&mut a, 0, 9).await;
    disconnect(a, job).await;

    let (mut c, job) = connect(&task).await;
    expect_block(&mut c, 1).await;
    reply(&mut c, 1, 2).await;
    expect_block(&mut c, 0).await;
    assert!(f.h.units(task.id()).await.unwrap().is_empty());
    reply(&mut c, 0, 1).await;
    completed(&f, c, job, &data).await;
    f.close().await;
}

#[tokio::test]
async fn interrupted_repair_discards_all_suspect_blocks_before_the_first_replacement() {
    let f = Fixture::new().await;
    let data = [
        vec![1; BLOCK],
        vec![2; BLOCK],
        vec![3; BLOCK],
        vec![4; BLOCK],
    ]
    .concat();
    let task = f.task(&data, data.len()).await;
    let (mut a, job) = connect(&task).await;
    expect_block(&mut a, 0).await;
    expect_block(&mut a, 1).await;
    reply(&mut a, 0, 9).await;
    expect_block(&mut a, 2).await;
    reply(&mut a, 2, 9).await;
    expect_block(&mut a, 3).await;
    disconnect(a, job).await;

    // C 补齐 1、3 后校验失败。继承的 0、2 都要作废，C 只来得及修好 0。
    let (mut c, job) = connect(&task).await;
    expect_block(&mut c, 1).await;
    expect_block(&mut c, 3).await;
    reply(&mut c, 3, 4).await;
    reply(&mut c, 1, 2).await;
    expect_block(&mut c, 0).await;
    expect_block(&mut c, 2).await;
    reply(&mut c, 0, 1).await;
    disconnect(c, job).await;

    let (mut d, job) = connect(&task).await;
    expect_block(&mut d, 2).await;
    reply(&mut d, 2, 3).await;
    completed(&f, d, job, &data).await;
    f.close().await;
}

#[tokio::test]
async fn second_bad_check_ends_the_session_and_the_next_peer_starts_fresh() {
    let f = Fixture::new().await;
    let data = [vec![1; BLOCK], vec![2; BLOCK]].concat();
    let task = f.task(&data, data.len()).await;
    let (mut a, job) = connect(&task).await;
    expect_block(&mut a, 0).await;
    expect_block(&mut a, 1).await;
    reply(&mut a, 0, 1).await;
    disconnect(a, job).await;

    // 错误其实来自 C。C 替换完全部继承数据仍失败时，不能再次循环补块。
    let (mut c, job) = connect(&task).await;
    expect_block(&mut c, 1).await;
    reply(&mut c, 1, 9).await;
    expect_block(&mut c, 0).await;
    reply(&mut c, 0, 1).await;
    assert_eq!(job.await.unwrap(), Err(BtError::Integrity(0)));
    assert!(f.h.units(task.id()).await.unwrap().is_empty());

    let (mut d, job) = connect(&task).await;
    for i in 0..2 {
        expect_block(&mut d, i).await;
        reply(&mut d, i, (i + 1) as u8).await;
    }
    completed(&f, d, job, &data).await;
    f.close().await;
}
