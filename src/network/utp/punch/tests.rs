//! 两端只持有出站许可。测试不启动 accept，也不给网络层入站名额。
use super::*;
use crate::{Bandwidth, ControlBudget, Direction};
use tokio::{
    io::AsyncReadExt,
    net::UdpSocket,
    time::{Duration, timeout},
};

const TIME: Duration = Duration::from_secs(4);

async fn endpoint() -> Endpoint {
    let net = crate::network::fixture::isolated(1, 1, TIME);
    let epoch = net.epoch();
    let budget = Bandwidth::new();
    for dir in [Direction::Download, Direction::Upload] {
        budget
            .set_control(
                dir,
                ControlBudget {
                    bytes_per_second: 1000000.try_into().unwrap(),
                    burst_bytes: 4096.try_into().unwrap(),
                    messages_per_second: 10000.try_into().unwrap(),
                    burst_messages: 100.try_into().unwrap(),
                    max_message: 1024.try_into().unwrap(),
                    max_waiters: 2.try_into().unwrap(),
                },
            )
            .unwrap();
    }
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let local = socket.local_addr().unwrap();
    Endpoint::attach(
        net,
        budget,
        epoch,
        socket,
        local,
        Arc::new(|a| a.ip().is_loopback()),
    )
    .unwrap()
}

fn routes(ep: &Endpoint, live: usize, crossing: usize) {
    let router = ep.router().unwrap();
    let r = router.routes.lock().unwrap();
    assert_eq!((r.live.len(), r.crossing.len()), (live, crossing));
}

#[tokio::test]
async fn simultaneous_syn_picks_one_direction_and_transfers_both_ways() {
    let (a, b) = tokio::join!(endpoint(), endpoint());
    let mut left = a.punch(b.local_addr()).unwrap();
    let mut right = b.punch(a.local_addr()).unwrap();
    routes(&a, 1, 1);
    routes(&b, 1, 1);
    timeout(TIME, async {
        tokio::try_join!(left.start(), right.start()).unwrap();
        assert_ne!(left.accepted_syn(), right.accepted_syn());
        for ep in [&a, &b] {
            routes(ep, 1, 0);
            assert!(ep.0.pending.lock().await.is_empty());
            for dir in [Direction::Download, Direction::Upload] {
                assert!(
                    ep.router()
                        .unwrap()
                        .budget
                        .control_usage(dir)
                        .messages
                        .transferred
                        > 0
                );
            }
        }
        left.retain_bt();
        right.retain_bt();
        left.write_all(b"abc").await.unwrap();
        right.write_all(b"xyz").await.unwrap();
        let mut bytes = [0; 3];
        left.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, *b"xyz");
        right.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, *b"abc");
        tokio::try_join!(left.close(), right.close()).unwrap();
    })
    .await
    .unwrap();
    drop((left, right));
    routes(&a, 0, 0);
    routes(&b, 0, 0);
    tokio::join!(a.shutdown(), b.shutdown());
}

#[tokio::test]
async fn only_authorized_remote_syn_can_cross_and_aborting_start_clears_match() {
    let ep = endpoint().await;
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = target.local_addr().unwrap();
    let other = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = ep.router().unwrap();
    let first = ep.punch(addr).unwrap();
    assert_eq!(
        ep.punch(addr).err().unwrap().kind(),
        io::ErrorKind::AddrInUse
    );
    {
        let r = router.routes.lock().unwrap();
        let id = r.crossing[&addr].wrapping_add(2);
        assert!(r.destination((addr, id), Kind::Syn).is_some());
        assert!(
            r.destination((other.local_addr().unwrap(), id), Kind::Syn)
                .is_none()
        );
        for kind in [Kind::State, Kind::Data, Kind::Reset, Kind::Fin] {
            assert!(r.destination((addr, id), kind).is_none());
        }
    }
    drop(first);
    routes(&ep, 0, 0);
    let stream = ep.punch(addr).unwrap();
    let mut buf = [0; 64];
    timeout(TIME, async {
        tokio::select! {
            res=stream.start()=>panic!("无对端响应不应提前完成 {res:?}"),
            x=target.recv(&mut buf)=>assert_eq!(x.unwrap(),20),
        }
    })
    .await
    .unwrap();
    routes(&ep, 1, 0);
    drop(stream);
    routes(&ep, 0, 0);
    let plain = ep.outgoing(addr).unwrap();
    routes(&ep, 1, 0);
    drop(plain);
    router.net.pause_bt_ports(true);
    assert_eq!(
        ep.punch(addr).err().unwrap().kind(),
        io::ErrorKind::Interrupted
    );
    drop(router);
    timeout(TIME, ep.shutdown()).await.unwrap();
}

/// 对端尚未处理 CONNECT 时首包被丢弃。交叉 SYN 只触发一次原编号的快速补发。
#[tokio::test]
async fn first_crossed_syn_recovers_lost_local_syn_once_before_rto() {
    crossed_syn(true).await;
}

/// 控制令牌已用完时，不能为了补发而阻塞对端的正常确认，也不能留下排队申请。
#[tokio::test]
async fn crossed_syn_skips_fast_retry_when_control_budget_is_exhausted() {
    crossed_syn(false).await;
}

async fn crossed_syn(allow_retry: bool) {
    use super::super::wire::Packet;
    let ep = endpoint().await;
    if !allow_retry {
        ep.router()
            .unwrap()
            .budget
            .set_control(
                Direction::Upload,
                ControlBudget {
                    bytes_per_second: 1024.try_into().unwrap(),
                    burst_bytes: 1024.try_into().unwrap(),
                    messages_per_second: 1.try_into().unwrap(),
                    burst_messages: 1.try_into().unwrap(),
                    max_message: 1024.try_into().unwrap(),
                    max_waiters: 1.try_into().unwrap(),
                },
            )
            .unwrap();
    }
    // 新桶初始为空，热改限额也不会赠送令牌。先确定地补满桶，再只计握手耗时。
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    let remote = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let stream = ep.punch(remote.local_addr().unwrap()).unwrap();
    let sender = async {
        let mut buf = [0; 128];
        let (n, from) = remote.recv_from(&mut buf).await.unwrap();
        let mut first = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(first.kind, Kind::Syn);
        // 使本端保留拨号方向，故意不确认首包，连续发两个相同的交叉 SYN。
        let mut crossed = first.clone();
        crossed.id = u16::MAX;
        crossed.seq = u16::MAX;
        for _ in 0..2 {
            remote.send_to(&crossed.encode(), from).await.unwrap();
        }
        if allow_retry {
            let n = remote.recv(&mut buf).await.unwrap();
            let retry = Packet::parse(&buf[..n]).unwrap();
            assert_eq!(
                (retry.kind, retry.id, retry.seq),
                (Kind::Syn, first.id, first.seq)
            );
        }
        first.kind = Kind::State;
        first.ack = first.seq;
        first.seq = 42;
        remote.send_to(&first.encode(), from).await.unwrap();
    };
    // 首次定时重传要等待一秒。收到交叉 SYN 后应在该计时器之前完成。
    timeout(Duration::from_millis(750), async {
        let (started, ()) = tokio::join!(stream.start(), sender);
        started.unwrap();
        assert!(!stream.accepted_syn());
    })
    .await
    .unwrap();
    let sent = ep.router().unwrap().budget.control_usage(Direction::Upload);
    let expected = if allow_retry { (2, 40) } else { (1, 20) };
    assert_eq!(
        (sent.messages.transferred, sent.bytes.transferred),
        expected
    );
    assert_eq!(sent.waiting, 0);
    assert_eq!(ep.retransmissions(), 0); // 数据和 FIN 重传独立计数
    routes(&ep, 1, 0);
    drop(stream);
    routes(&ep, 0, 0);
    timeout(TIME, ep.shutdown()).await.unwrap();
}

/// 另一端也可以像普通 µTP 监听器一样直接回复 STATE。
#[tokio::test]
async fn ordinary_state_can_finish_a_punch_without_an_inbound_permit() {
    use super::super::wire::Packet;
    let ep = endpoint().await;
    let remote = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut stream = ep.punch(remote.local_addr().unwrap()).unwrap();
    let sender = async {
        let mut buf = [0; 128];
        let (n, from) = remote.recv_from(&mut buf).await.unwrap();
        let mut p = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(p.kind, Kind::Syn);
        p.kind = Kind::State;
        p.ack = p.seq;
        p.seq = u16::MAX;
        remote.send_to(&p.encode(), from).await.unwrap();
        p.kind = Kind::Data;
        p.body = bytes::Bytes::from_static(b"abc");
        remote.send_to(&p.encode(), from).await.unwrap();
    };
    timeout(TIME, async {
        let (started, ()) = tokio::join!(stream.start(), sender);
        started.unwrap();
        assert!(!stream.accepted_syn());
        let mut bytes = [0; 3];
        stream.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, *b"abc");
    })
    .await
    .unwrap();
    routes(&ep, 1, 0);
    drop(stream);
    routes(&ep, 0, 0);
    timeout(TIME, ep.shutdown()).await.unwrap();
}

/// libtorrent 出站 SYN 的窗口为 0。即使对端编号更大，也要接受它的 SYN，
/// 同时核对编号和序号由 65535 回绕至 0 后的数据分派及路由回收。
#[tokio::test]
async fn crossing_zero_window_syn_selects_remote_and_rekeys_on_wrap() {
    crossed_zero_window(&[Kind::State]).await;
}

/// 两条都可能成功。网络重复投递 STATE 不应使交叉 SYN 的等待提前结束。
#[tokio::test]
async fn repeated_state_does_not_preempt_the_crossed_syn() {
    crossed_zero_window(&[Kind::State, Kind::State]).await;
}

/// 对端可以先关闭应答本机的流，再用自己发起的流完成连接。编号不同的
/// RESET 不能代替对端声明放弃另一个方向。
#[tokio::test]
async fn reset_of_the_outgoing_direction_does_not_cancel_the_crossed_syn() {
    crossed_zero_window(&[Kind::State, Kind::Reset]).await;
    crossed_zero_window(&[Kind::Reset]).await;
}

/// 用虚拟时钟验证持续收到旧方向回复不会提前结束选择或逐包延长 100 ms 时限。
#[tokio::test(start_paused = true)]
async fn duplicate_replies_share_a_single_deadline() {
    use super::super::wire::Packet;
    let ep = endpoint().await;
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let remote = peer.local_addr().unwrap();
    let router = ep.router().unwrap();
    let punch = Punch::reserve(&router, &mut router.routes.lock().unwrap(), (remote, 7)).unwrap();
    for kind in [Kind::State, Kind::Reset] {
        let mut raw = [0; 20];
        raw[0] = (kind as u8) << 4 | 1;
        raw[3] = 7;
        let next = || Arrival {
            packet: Packet::parse(&raw).unwrap(),
            remote,
            at: Instant::now(),
            generation: 1,
        };
        let (tx, mut rx) = mpsc::channel(4);
        let mut reply = next();
        let begin = Instant::now();
        let (queued, ()) = tokio::join!(punch.wait_for_crossing(&mut rx, &mut reply), async {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(25)).await;
                tx.try_send(next()).unwrap();
            }
        });
        assert!(queued.unwrap().is_none());
        assert_eq!(reply.packet.kind, kind);
        assert!((100..=101).contains(&begin.elapsed().as_millis()));
    }
    drop((punch, router));
    routes(&ep, 0, 0);
    timeout(TIME, ep.shutdown()).await.unwrap();
}

async fn crossed_zero_window(replies: &[Kind]) {
    use super::super::wire::Packet;
    let ep = endpoint().await;
    let remote = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut stream = ep.punch(remote.local_addr().unwrap()).unwrap();
    let sender = async {
        let mut buf = [0; 128];
        let (n, from) = remote.recv_from(&mut buf).await.unwrap();
        let mut p = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(p.kind, Kind::Syn);
        assert!(p.window > 0);
        // 模拟对本机拨号的回复早于并行发起的 SYN 到达。
        for &kind in replies {
            let mut state = p.clone();
            state.kind = kind;
            state.ack = p.seq;
            state.seq = 42;
            remote.send_to(&state.encode(), from).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        p.id = u16::MAX;
        p.seq = u16::MAX;
        p.window = 0;
        remote.send_to(&p.encode(), from).await.unwrap();
        let n = remote.recv(&mut buf).await.unwrap();
        let ack = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(
            (ack.kind, ack.id, ack.ack),
            (Kind::State, u16::MAX, u16::MAX)
        );
        // 首次确认丢失，原编号重传的 SYN 应沿用既有流和相同的初始序号。
        remote.send_to(&p.encode(), from).await.unwrap();
        let n = remote.recv(&mut buf).await.unwrap();
        let replay = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(
            (replay.kind, replay.id, replay.seq, replay.ack),
            (Kind::State, ack.id, ack.seq, ack.ack)
        );
        p.kind = Kind::Data;
        p.id = 0;
        p.seq = 0;
        p.window = 65536;
        p.ack = ack.seq.wrapping_sub(1);
        p.body = bytes::Bytes::from_static(b"abc");
        remote.send_to(&p.encode(), from).await.unwrap();
    };
    timeout(TIME, async {
        tokio::join!(
            async {
                stream.start().await.unwrap();
                assert!(stream.accepted_syn());
            },
            sender
        );
        let mut bytes = [0; 3];
        stream.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, *b"abc");
    })
    .await
    .unwrap();
    routes(&ep, 1, 0);
    drop(stream);
    routes(&ep, 0, 0);
    timeout(TIME, ep.shutdown()).await.unwrap();
}

/// 双方正文均已确认，参考端同时发送 FIN 后即退出，不再单独回复我方 FIN。
#[tokio::test]
async fn crossed_fins_close_without_an_extra_ack_and_replay_final_state() {
    use super::super::wire::Packet;
    let ep = endpoint().await;
    let remote = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let stream = ep.outgoing(remote.local_addr().unwrap()).unwrap();
    let sender = async {
        let mut buf = [0; 128];
        let (n, from) = remote.recv_from(&mut buf).await.unwrap();
        let mut p = Packet::parse(&buf[..n]).unwrap();
        p.kind = Kind::State;
        p.ack = p.seq;
        p.seq = 123;
        remote.send_to(&p.encode(), from).await.unwrap();
        let n = remote.recv(&mut buf).await.unwrap();
        let fin = Packet::parse(&buf[..n]).unwrap();
        assert_eq!(fin.kind, Kind::Fin);
        assert_eq!(fin.seq, p.ack.wrapping_add(1));
        p.kind = Kind::Fin;
        remote.send_to(&p.encode(), from).await.unwrap();
        let n = remote.recv(&mut buf).await.unwrap();
        let ack = Packet::parse(&buf[..n]).unwrap();
        assert_eq!((ack.kind, ack.ack), (Kind::State, p.seq));
        p
    };
    timeout(TIME, async {
        let ((), fin) = tokio::join!(
            async {
                stream.start().await.unwrap();
                stream.close().await.unwrap();
            },
            sender
        );
        drop(stream);
        routes(&ep, 0, 0);
        let mut buf = [0; 128];
        remote
            .send_to(&fin.encode(), ep.local_addr())
            .await
            .unwrap();
        let n = remote.recv(&mut buf).await.unwrap();
        let ack = Packet::parse(&buf[..n]).unwrap();
        assert_eq!((ack.kind, ack.ack), (Kind::State, fin.seq));
    })
    .await
    .unwrap();
    timeout(TIME, ep.shutdown()).await.unwrap();
}
