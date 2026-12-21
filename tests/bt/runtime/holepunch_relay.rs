//! B 由真实运行时驱动。Tracker 只提供两个回环对端，A 和 C 独立构造扩展消息。
use super::*;
use crate::encoding::{bytes, dict, int};
use download_kernel::runtime::BtUtp;
use std::net::SocketAddr;

async fn neighbor(site: &TcpListener, hash: [u8; 20], id: [u8; 20]) -> TcpStream {
    timeout(TIME, async {
        let (mut s, _) = site.accept().await.unwrap();
        s.set_nodelay(true).unwrap();
        let mut raw = [0; 68];
        s.read_exact(&mut raw).await.unwrap();
        assert_eq!(raw.as_slice(), extended(hash, OUR));
        s.write_all(&extended(hash, id)).await.unwrap();
        let hello = read(&mut s).await;
        assert_eq!(hello[..2], [20, 0]);
        let code = b"12:ut_holepunchi3e";
        assert!(hello.windows(code.len()).any(|w| w == code));
        assert_eq!(read(&mut s).await, [5, 0]);
        s
    })
    .await
    .unwrap()
}

async fn relay(dir: &TempDir, forward: bool) -> (Runtime, BtTask, TcpStream, TcpStream) {
    let app = open(dir).await;
    let (tracker, a, c) = (server().await, server().await, server().await);
    let mut exchange = pex::settings();
    if forward {
        exchange.forward = Arc::new(|to, addr| to.ip().is_loopback() && addr.ip().is_loopback());
    }
    let config = BtConfig {
        connection: Config {
            expected_peer: None,
            idle_timeout: TIME * 3,
            ..config()
        },
        utp: Some(Arc::new(BtUtp::after_tcp(
            dht::local().into(),
            exchange.peer.clone(),
        ))),
        pex: Some(exchange),
        ..settings()
    };
    let task = app
        .add_bt(source(dir, &tracker, false), Arc::new(config), false)
        .await
        .unwrap();
    let mut peers = compact(a.local_addr().unwrap());
    peers.extend(compact(c.local_addr().unwrap()));
    assert!(
        reply(&tracker, &response(&peers))
            .await
            .contains("event=started")
    );
    let hash = tracker::torrent(&[endpoint(&tracker)], false).info_hash();
    let (a, c) = tokio::join!(neighbor(&a, hash, THEIR), neighbor(&c, hash, [3; 20]));
    (app, task, a, c)
}

// 用后续元数据请求的拒绝响应，确定 B 已处理完同一方向的前序消息。
async fn barrier(s: &mut TcpStream) {
    send(s, b"\x14\x01d8:msg_typei0e5:piecei0ee").await;
    assert_eq!(read(s).await, b"\x14\x0fd8:msg_typei2e5:piecei0ee");
}

async fn negotiate(s: &mut TcpStream, id: usize) {
    let ids = dict(&[(b"ut_holepunch", int(id)), (b"ut_metadata", int(15))]);
    send(s, &[vec![20, 0], dict(&[(b"m", ids)])].concat()).await;
    barrier(s).await;
}

fn message(id: u8, kind: u8, addr: SocketAddr, error: u32) -> Vec<u8> {
    let mut data = vec![20, id, kind, 0];
    data.extend(compact(addr));
    data.extend(error.to_be_bytes());
    data
}

async fn close(app: Runtime, mut task: BtTask) {
    command(&app, Command::Remove(task.id())).await;
    wait(&mut task, BtState::Removed).await;
    let view = app.management().session().await.unwrap();
    assert_eq!((view.network.connected, view.network.dialing), (0, 0));
    assert_eq!(view.windows, Default::default());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn relay_forwards_connect_with_each_neighbors_extension_id() {
    let dir = tempfile::tempdir().unwrap();
    let (app, task, mut a, mut c) = relay(&dir, true).await;
    let (alice, carol) = (a.local_addr().unwrap(), c.local_addr().unwrap());
    negotiate(&mut c, 23).await;
    negotiate(&mut a, 17).await;
    // A 补充开启 PEX，B 应保留之前协商的打洞编号并通告 C 已声明支持打洞。
    send(&mut a, b"\x14\0d1:md6:ut_pexi9eee").await;
    let update = dict(&[
        (b"added", bytes(&compact(carol))),
        (b"added.f", bytes(&[0x18])),
    ]);
    assert_eq!(read(&mut a).await, [vec![20, 9], update].concat());
    // libtorrent 发出的 Rendezvous 不带末尾的四字节零码。
    let mut request = message(3, 0, carol, 0);
    request.truncate(request.len() - 4);
    send(&mut a, &request).await;
    assert_eq!(read(&mut a).await, message(17, 1, carol, 0));
    assert_eq!(read(&mut c).await, message(23, 1, alice, 0));
    let view = app.management().session().await.unwrap();
    assert_eq!((view.network.connected, view.network.dialing), (2, 0));
    assert_eq!(view.windows, Default::default());
    close(app, task).await;
}

#[tokio::test]
async fn relay_ignores_unnegotiated_requests_and_echoes_failed_targets() {
    let dir = tempfile::tempdir().unwrap();
    let (app, task, mut a, mut c) = relay(&dir, true).await;
    let carol = c.local_addr().unwrap();
    negotiate(&mut a, 0).await;
    negotiate(&mut c, 23).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    barrier(&mut a).await;
    negotiate(&mut a, 17).await;
    negotiate(&mut c, 0).await;
    // 未登记的地址不能触发 B 主动拨号。错误中必须原样回显该地址及端口。
    let unknown = server().await;
    for (address, code) in [
        (carol, 3),                         // C 已撤回支持
        (unknown.local_addr().unwrap(), 2), // B 没有连接该节点
        (a.peer_addr().unwrap(), 4),        // 指向 B 自身
        (dht::local().into(), 1),           // 无效的零端口
    ] {
        advance_peer_clock(2).await;
        send(&mut a, &message(3, 0, address, 0)).await;
        assert_eq!(read(&mut a).await, message(17, 2, address, code));
    }
    barrier(&mut c).await;
    quiet(&unknown).await;
    close(app, task).await;
}

#[tokio::test]
async fn relay_obeys_forwarding_policy_even_when_both_peers_support_holepunch() {
    let dir = tempfile::tempdir().unwrap();
    let (app, task, mut a, mut c) = relay(&dir, false).await;
    let carol = c.local_addr().unwrap();
    negotiate(&mut a, 17).await;
    negotiate(&mut c, 23).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 2, carol, 2));
    // 禁止公开地址时，即使两端都已握手，也不给 C 发送 A 的地址。
    barrier(&mut c).await;
    negotiate(&mut c, 0).await;
    advance_peer_clock(2).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 2, carol, 2));
    close(app, task).await;
}
