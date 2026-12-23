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

fn relay_config(forward: bool) -> Arc<BtConfig> {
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
    Arc::new(config)
}

async fn relay(dir: &TempDir, forward: bool) -> (Runtime, BtTask, TcpStream, TcpStream) {
    let app = open(dir).await;
    let (tracker, a, c) = (server().await, server().await, server().await);
    let config = relay_config(forward);
    let task = app
        .add_bt(source(dir, &tracker, false), config, false)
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

async fn inbound_relay(app: &mut Runtime, dir: &TempDir) -> (BtTask, TcpStream, TcpStream) {
    let (tracker, listener, target) = (server().await, server().await, server().await);
    let broker = listener.local_addr().unwrap();
    let config = relay_config(true);
    app.listen_bt(
        listener,
        config.clone(),
        Arc::new(|addr| addr.ip().is_loopback()),
    )
    .unwrap();
    let task = app
        .add_bt(source(dir, &tracker, false), config, false)
        .await
        .unwrap();
    announce(&tracker, &target).await;
    let hash = tracker::torrent(&[endpoint(&tracker)], false).info_hash();
    let mut c = neighbor(&target, hash, [3; 20]).await;
    negotiate(&mut c, 23).await;
    let a = connect_inbound(broker, hash, THEIR, 17).await;
    (task, a, c)
}

async fn connect_inbound(
    broker: SocketAddr,
    hash: [u8; 20],
    id: [u8; 20],
    code: usize,
) -> TcpStream {
    let mut a = TcpStream::connect(broker).await.unwrap();
    a.set_nodelay(true).unwrap();
    a.write_all(&extended(hash, id)).await.unwrap();
    let mut hello = [0; 68];
    timeout(TIME, a.read_exact(&mut hello))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hello.as_slice(), extended(hash, OUR));
    assert_eq!(&read(&mut a).await[..2], [20, 0]);
    assert_eq!(read(&mut a).await, [5, 0]);
    negotiate(&mut a, code).await;
    a
}

fn port_update(port: u16) -> Vec<u8> {
    [vec![20, 0], dict(&[(b"p", int(usize::from(port)))])].concat()
}

#[tokio::test]
async fn tcp_initiator_needs_a_declared_port_before_relaying_to_c() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (task, mut a, mut c) = inbound_relay(&mut app, &dir).await;
    let carol = c.local_addr().unwrap();
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 2, carol, 2));
    // C 不应收到 A 临时 TCP 源端口。后续握手明确声明监听端口后才准许转发。
    barrier(&mut c).await;
    let advertised = server().await;
    let alice = advertised.local_addr().unwrap();
    send(&mut a, &port_update(alice.port())).await;
    barrier(&mut a).await;
    advance_peer_clock(2).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 1, carol, 0));
    assert_eq!(read(&mut c).await, message(23, 1, alice, 0));
    let relay = app.management().session().await.unwrap().bt_quality.relay;
    assert_eq!((relay.missing_endpoint, relay.rejected), (1, 1));
    assert_eq!((relay.queued, relay.connect_frames_sent), (1, 2));
    close(app, task).await;
}

#[tokio::test]
async fn withdrawing_tcp_port_cancels_both_queued_connects_before_the_next_introduction() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = common::limits();
    limits.inbound = 4;
    let mut config = runtime_config(limits);
    config.control_upload.burst_messages = 1.try_into().unwrap();
    config.control_upload.messages_per_second = 50.try_into().unwrap();
    let mut app = Runtime::open_trial(config, dir.path()).await.unwrap();
    let (task, mut a, mut c) = inbound_relay(&mut app, &dir).await;
    let carol = c.local_addr().unwrap();
    let (old, new) = (server().await, server().await);
    let alice = new.local_addr().unwrap();
    send(&mut a, &port_update(old.local_addr().unwrap().port())).await;
    // 冻结控制预算，用一次元数据响应消耗唯一的令牌。两份 CONNECT 均须排队。
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    // 等待真实 TCP 回环时保持一个就绪任务，避免 Tokio 自动推进虚拟时间并补充令牌。
    let deadline = std::time::Instant::now() + TIME;
    tokio::select! {
        _ = async {
            barrier(&mut a).await;
            send_parked(&app, &mut a, &message(3, 0, carol, 0)).await;
            let view = app.management().session().await.unwrap();
            assert_eq!(view.bt_quality.relay.queued, 1);
            assert_eq!(view.bt_quality.relay.connect_frames_sent, 0);
            send_parked(&app, &mut a, &port_update(0)).await;
        } => {}
        _ = async {
            while std::time::Instant::now() < deadline {
                tokio::task::yield_now().await;
            }
        } => panic!("等待排队和端口撤回超时"),
    }
    tokio::time::resume();
    // 前一代端口已撤回，两侧都不能再收到旧 CONNECT。
    barrier(&mut a).await;
    barrier(&mut c).await;
    let view = app.management().session().await.unwrap();
    assert_eq!(view.control_upload.waiting, 0);
    assert_eq!(view.bt_quality.relay.connect_frames_sent, 0);
    send(&mut a, &port_update(alice.port())).await;
    barrier(&mut a).await;
    advance_peer_clock(2).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 1, carol, 0));
    assert_eq!(read(&mut c).await, message(23, 1, alice, 0));
    close(app, task).await;
}

#[tokio::test]
async fn relay_rejects_ambiguous_nat_ports_and_never_substitutes_another_peer() {
    let dir = tempfile::tempdir().unwrap();
    let mut app = open(&dir).await;
    let (task, mut a, mut c) = inbound_relay(&mut app, &dir).await;
    let hash = Torrent::parse(&single(b"data", 4)).unwrap().info_hash();
    let mut d = connect_inbound(a.peer_addr().unwrap(), hash, [4; 20], 31).await;
    // 两个不同 Peer 在同一个 NAT 后声明相同的 TCP 监听端口。无法确认 C 想找谁。
    let shared = server().await;
    let alice = shared.local_addr().unwrap();
    for s in [&mut a, &mut d] {
        send(s, &port_update(alice.port())).await;
        barrier(s).await;
    }
    send(&mut c, &message(3, 0, alice, 0)).await;
    assert_eq!(read(&mut c).await, message(23, 2, alice, 2));
    barrier(&mut a).await;
    barrier(&mut d).await;
    // A 与 D 同时宣告同一地址时，也不能将此地址作为 A 的端点转交给 C。
    let carol = c.local_addr().unwrap();
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 2, carol, 2));
    barrier(&mut c).await;
    advance_peer_clock(2).await;
    // D 改为声明 B 已主动连接的 C 端口。即使 C 撤回支持也不能把邀请给 D。
    send(&mut d, &port_update(carol.port())).await;
    barrier(&mut d).await;
    negotiate(&mut c, 0).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 2, carol, 3));
    barrier(&mut d).await;
    negotiate(&mut c, 23).await;
    advance_peer_clock(2).await;
    send(&mut a, &message(3, 0, carol, 0)).await;
    assert_eq!(read(&mut a).await, message(17, 1, carol, 0));
    assert_eq!(read(&mut c).await, message(23, 1, alice, 0));
    barrier(&mut d).await;
    close(app, task).await;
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
    let relay = view.bt_quality.relay;
    assert_eq!((relay.missing_endpoint, relay.rejected), (0, 0));
    assert_eq!((relay.queued, relay.connect_frames_sent), (1, 2));
    assert_eq!((view.network.connected, view.network.dialing), (2, 0));
    assert_eq!(view.windows, Default::default());
    close(app, task).await;
}

// 暂停期间不能用元数据请求等待回执。跟一条保活帧，确认对端已读过增量的边界。
async fn send_parked(app: &Runtime, s: &mut TcpStream, msg: &[u8]) {
    let received = || async {
        app.management()
            .session()
            .await
            .unwrap()
            .bt_traffic
            .peer_tcp
            .received
    };
    let end = received().await + (4 + msg.len() + 4) as u128;
    send(s, msg).await;
    send(s, &[]).await;
    timeout(TIME, async {
        while received().await < end {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn paused_relay_respects_disabled_and_renumbered_extensions() {
    for code in [0, 31] {
        let dir = tempfile::tempdir().unwrap();
        let (app, mut task, mut a, mut c) = relay(&dir, true).await;
        let (alice, carol) = (a.local_addr().unwrap(), c.local_addr().unwrap());
        negotiate(&mut a, 17).await;
        negotiate(&mut c, 23).await;
        command(&app, Command::Pause(Target::Task(task.id()))).await;
        wait(&mut task, BtState::Paused).await;
        let ids = dict(&[(b"ut_holepunch", int(code))]);
        let update = [vec![20, 0], dict(&[(b"m", ids)])].concat();
        send_parked(&app, &mut c, &update).await;
        // 不应答元数据，也不把会合请求积压到恢复后发送。
        send_parked(&app, &mut a, &message(3, 0, carol, 0)).await;
        send_parked(&app, &mut c, b"\x14\x01d8:msg_typei0e5:piecei0ee").await;
        for s in [&mut a, &mut c] {
            assert!(
                timeout(Duration::from_millis(30), s.read_u8())
                    .await
                    .is_err()
            );
        }
        command(&app, Command::Resume(Target::Task(task.id()))).await;
        wait(&mut task, BtState::Downloading).await;
        barrier(&mut c).await;
        barrier(&mut a).await;
        send(&mut a, &message(3, 0, carol, 0)).await;
        if code == 0 {
            assert_eq!(read(&mut a).await, message(17, 2, carol, 3));
            barrier(&mut c).await;
        } else {
            assert_eq!(read(&mut a).await, message(17, 1, carol, 0));
            assert_eq!(read(&mut c).await, message(code as u8, 1, alice, 0));
        }
        close(app, task).await;
    }
}

#[tokio::test]
async fn paused_pex_discards_additions_and_honors_withdrawals_in_the_same_frame() {
    for withdraw in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (app, mut task, mut a, mut c) = relay(&dir, false).await;
        let (old, new) = (server().await, server().await);
        let old_addr = old.local_addr().unwrap();
        let hash = Torrent::parse(&single(b"data", 4)).unwrap().info_hash();
        negotiate(&mut c, 23).await;
        pex::report(&mut a, old_addr).await;
        let d = neighbor(&old, hash, [4; 20]).await;
        command(&app, Command::Pause(Target::Task(task.id()))).await;
        wait(&mut task, BtState::Paused).await;
        let mut fields = vec![(&b"added"[..], bytes(&compact(new.local_addr().unwrap())))];
        if withdraw {
            fields.push((b"dropped", bytes(&compact(old_addr))));
        }
        let msg = [vec![20, 2], dict(&fields)].concat();
        send_parked(&app, &mut a, &msg).await;
        drop(d);
        timeout(TIME, async {
            while app.management().session().await.unwrap().network.connected != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        command(&app, Command::Resume(Target::Task(task.id()))).await;
        wait(&mut task, BtState::Downloading).await;
        barrier(&mut a).await;
        barrier(&mut c).await;
        // 对照组中未被撤回的旧引荐应重新拨号。
        if withdraw {
            quiet(&old).await;
        } else {
            let _reconnected = neighbor(&old, hash, [4; 20]).await;
        }
        quiet(&new).await;
        close(app, task).await;
    }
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
        (
            (
                a.peer_addr().unwrap().ip(),
                pex::settings().port.unwrap().get(),
            )
                .into(),
            4,
        ), // B 对外声明的监听端口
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
