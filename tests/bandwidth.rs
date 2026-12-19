use download_kernel::{
    Direction::{self, *},
    Engine, Limit,
    Protocol::{self, *},
    Run, Scope, TaskId, TaskKey,
};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    task::yield_now,
    time::{Instant, advance},
};

#[path = "bandwidth/settlement.rs"]
mod settlement;

fn rate(n: u64, burst: u64) -> Limit {
    Limit::Rate {
        bytes_per_second: n.try_into().unwrap(),
        burst: burst.try_into().unwrap(),
    }
}

fn download(e: &mut Engine, protocol: Protocol) -> (TaskId, Run) {
    let id = e
        .add(
            TaskKey {
                protocol,
                fingerprint: "test".into(),
                destination: "fixture".into(),
            },
            1000,
            false,
        )
        .unwrap();
    let run = e.download(id).unwrap();
    (id, run)
}

fn dir(d: Direction) -> Scope {
    Scope::Direction(d)
}

#[tokio::test(start_paused = true)]
async fn peer_caps_span_tasks_but_not_protocols_and_skip_blocked_head() {
    use download_kernel::PeerId;
    let mut e = Engine::default();
    let (id, a) = download(&mut e, Bt);
    let (_, other) = download(&mut e, Ed2k);
    let b = e
        .add(
            TaskKey {
                protocol: Bt,
                fingerprint: "second".into(),
                destination: "fixture".into(),
            },
            1000,
            false,
        )
        .unwrap();
    let peer = PeerId(1.try_into().unwrap());
    let second = PeerId(2.try_into().unwrap());
    let cap = Scope::Peer(Bt, peer, Download);
    let g = e.bandwidth();
    g.set_limit(cap, Limit::Blocked);
    g.set_limit(Scope::Task(id, Download), rate(4, 4));
    g.set_limit(dir(Download), rate(20, 20));
    let waiting = a.clone().with_peer(peer);
    assert!(waiting.is_blocked());
    let blocked = tokio::spawn(async move { waiting.transfer(0, 20, Ok).await });
    yield_now().await;
    advance(Duration::from_secs(1)).await;
    let start = Instant::now();
    assert_eq!(a.with_peer(second).transfer(0, 20, Ok).await.unwrap(), 4);
    assert_eq!(other.with_peer(peer).transfer(0, 20, Ok).await.unwrap(), 16);
    assert_eq!(Instant::now(), start);
    assert!(!blocked.is_finished());
    assert_eq!(g.waiting(Scope::Combined), 1);
    assert_eq!(g.waiting(Scope::Task(id, Download)), 1);
    assert_eq!(g.waiting(cap), 1);
    assert_eq!(g.waiting(Scope::Peer(Bt, second, Download)), 0);
    assert_eq!(g.waiting(Scope::Peer(Ed2k, peer, Download)), 0);
    g.set_limit(cap, rate(6, 6));
    advance(Duration::from_secs(1)).await;
    assert_eq!(blocked.await.unwrap().unwrap(), 4);
    assert_eq!(g.waiting(Scope::Combined), 0);
    let second_task = e.download(b).unwrap().with_peer(peer);
    assert_eq!(second_task.transfer(0, 20, Ok).await.unwrap(), 2);
    assert_eq!(g.usage(cap).transferred, 6);
    assert_eq!(g.usage(dir(Download)).transferred, 26);
    e.remove(id).unwrap();
    assert_eq!(g.usage(Scope::Task(id, Download)).transferred, 0);
    g.set_limit(cap, Limit::Unlimited);
    assert_eq!(g.usage(cap).held, 0);
}

#[tokio::test(start_paused = true)]
async fn peer_cap_added_or_removed_during_io_is_settled_only_once() {
    let mut e = Engine::default();
    let (_, run) = download(&mut e, Bt);
    let peer = download_kernel::PeerId(42.try_into().unwrap());
    let run = run.with_peer(peer);
    let g = e.bandwidth();
    let cap = Scope::Peer(Bt, peer, Download);
    run.transfer(0, 10, |n| {
        g.set_limit(cap, rate(4, 4));
        Ok(n)
    })
    .await
    .unwrap();
    advance(Duration::from_secs(1)).await;
    run.transfer(0, 10, |n| {
        assert_eq!(n, 4);
        g.set_limit(cap, Limit::Unlimited);
        assert_eq!(g.usage(cap).held, 4);
        assert_eq!(g.waiting(cap), 0);
        Ok(2)
    })
    .await
    .unwrap();
    assert_eq!(g.usage(cap).held, 0);
    assert_eq!(g.usage(Scope::Combined).transferred, 12);
}

#[tokio::test(start_paused = true)]
async fn no_preallocation_refunds_short_io_even_on_error() {
    let mut e = Engine::default();
    let (_, h) = download(&mut e, Http);
    let (_, b) = download(&mut e, Bt);
    let (_, d) = download(&mut e, Ed2k);
    let governor = e.bandwidth();
    governor.set_limit(dir(Download), rate(12, 12));
    advance(Duration::from_secs(10)).await;
    assert_eq!(h.transfer(0, 100, Ok).await.unwrap(), 12);
    advance(Duration::from_secs(1)).await;
    let start = Instant::now();
    assert_eq!(
        b.transfer(0, 99, |grant| {
            assert_eq!(grant, 12);
            Ok(2)
        })
        .await
        .unwrap(),
        2
    );
    let err = d
        .transfer(0, 10, |_| Err(ErrorKind::WouldBlock.into()))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::WouldBlock);
    assert_eq!(h.transfer(0, 100, Ok).await.unwrap(), 10);
    let stats = governor.usage(dir(Download));
    assert_eq!((stats.transferred, stats.refunded, stats.held), (24, 20, 0));
    assert_eq!(Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn single_engine_three_downloads_two_uploads_combined_and_directional_limits() {
    let mut e = Engine::default();
    let (_, http) = download(&mut e, Http);
    let (bt_id, bt) = download(&mut e, Bt);
    let (ed_id, ed) = download(&mut e, Ed2k);
    e.verified(&bt, 0..16).unwrap();
    e.verified(&ed, 0..16).unwrap();
    let bt_up = e.upload(bt_id, 0..16).unwrap();
    let ed_up = e.upload(ed_id, 0..16).unwrap();
    let g = e.bandwidth();
    g.set_limit(dir(Download), rate(12, 12));
    g.set_limit(dir(Upload), rate(4, 4));
    g.set_limit(Scope::Combined, rate(14, 14));
    advance(Duration::from_secs(1)).await;
    let start = Instant::now();
    let (a, b, c, d, f) = tokio::join!(biased;
        http.transfer(0,7,Ok),bt.transfer(0,2,Ok),ed.transfer(0,1,Ok),
        bt_up.transfer(0,1,Ok),ed_up.transfer(0,10,Ok));
    assert_eq!(
        [a.unwrap(), b.unwrap(), c.unwrap(), d.unwrap(), f.unwrap()],
        [7, 2, 1, 1, 3]
    );
    assert_eq!(g.usage(dir(Download)).transferred, 10);
    assert_eq!(g.usage(dir(Upload)).transferred, 4);
    assert_eq!(g.usage(Scope::Combined).transferred, 14);
    assert_eq!(Instant::now(), start);
    assert_eq!(ed.transfer(0, 12, Ok).await.unwrap(), 1);
    assert!(start.elapsed() >= Duration::from_millis(71));
}

#[tokio::test(start_paused = true)]
async fn skip_blocked_protocol_and_cancel_a_waiter() {
    let mut e = Engine::default();
    let (id, bt) = download(&mut e, Bt);
    let (_, h) = download(&mut e, Http);
    let g = e.bandwidth();
    g.set_limit(Scope::Protocol(Bt, Download), Limit::Blocked);
    g.set_limit(dir(Download), rate(100, 100));
    let waiter =
        tokio::spawn(async move { bt.transfer(0, 20, |_| panic!("cancelled operation")).await });
    yield_now().await;
    advance(Duration::from_secs(1)).await;
    assert_eq!(h.transfer(0, 100, Ok).await.unwrap(), 100);
    assert!(!waiter.is_finished());
    e.pause(id).unwrap();
    assert_eq!(
        waiter.await.unwrap().unwrap_err().kind(),
        ErrorKind::Interrupted
    );
    assert_eq!(g.usage(Scope::Combined).held, 0);
    e.resume(id).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_hundred_connections_have_one_task_position() {
    let mut e = Engine::default();
    let (_, a) = download(&mut e, Bt);
    let (_, b) = download(&mut e, Http);
    let (_, c) = download(&mut e, Ed2k);
    let g = e.bandwidth();
    g.set_limit(dir(Download), Limit::Blocked);
    let (tx, mut rx) = mpsc::unbounded_channel();
    for i in 0..102 {
        let (label, run) = match i {
            100 => ("http", b.clone()),
            101 => ("ed", c.clone()),
            _ => ("bt", a.clone()),
        };
        let sender = tx.clone();
        tokio::spawn(async move {
            run.transfer(0, 1, |n| {
                sender.send(label).unwrap();
                Ok(n)
            })
            .await
            .unwrap();
        });
        yield_now().await;
    }
    drop(tx);
    g.set_limit(dir(Download), rate(10, 1));
    let mut labels = Vec::new();
    while let Some(label) = rx.recv().await {
        labels.push(label);
    }
    assert_eq!(labels.len(), 102);
    assert_eq!(&labels[..3], &["bt", "http", "ed"]);
    assert_eq!(g.usage(dir(Download)).transferred, 102);
}

#[tokio::test(start_paused = true)]
async fn delayed_timer_hands_wakeup_to_a_newly_ready_queue_head() {
    let mut e = Engine::default();
    let (_, bt) = download(&mut e, Bt);
    let (_, http) = download(&mut e, Http);
    let g = e.bandwidth();
    g.set_limit(Scope::Combined, Limit::Blocked);
    g.set_limit(Scope::Protocol(Bt, Download), rate(500, 1));
    g.set_limit(Scope::Protocol(Http, Download), rate(1000, 1));
    let a = tokio::spawn(async move { bt.transfer(0, 1, Ok).await });
    yield_now().await;
    let b = tokio::spawn(async move { http.transfer(0, 1, Ok).await });
    yield_now().await;
    g.set_limit(Scope::Combined, Limit::Unlimited);
    yield_now().await;
    // HTTP 拿到 1ms 的定时器。模拟运行时延迟 10ms 后，两者均已有令牌。
    advance(Duration::from_millis(10)).await;
    let (x, y) = tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(a, b) })
        .await
        .unwrap();
    assert_eq!(x.unwrap().unwrap() + y.unwrap().unwrap(), 2);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_future_does_not_block_successors() {
    let mut e = Engine::default();
    let (_, a) = download(&mut e, Bt);
    let (_, b) = download(&mut e, Ed2k);
    let g = e.bandwidth();
    g.set_limit(dir(Download), Limit::Blocked);
    let front = tokio::spawn(async move { a.transfer(0, 40, Ok).await });
    yield_now().await;
    let next = tokio::spawn(async move { b.transfer(0, 40, Ok).await });
    yield_now().await;
    front.abort();
    assert!(front.await.unwrap_err().is_cancelled());
    g.set_limit(dir(Download), Limit::Unlimited);
    assert_eq!(next.await.unwrap().unwrap(), 40);
}

#[tokio::test(start_paused = true)]
async fn hot_update_clips_credit_and_inflight_refund_cannot_mint_more() {
    let mut e = Engine::default();
    let (_, a) = download(&mut e, Ed2k);
    let g = e.bandwidth();
    g.set_limit(dir(Download), rate(100, 100));
    advance(Duration::from_secs(1)).await;
    let n = a
        .transfer(0, 100, |n| {
            assert_eq!(n, 100);
            assert_eq!(g.usage(dir(Download)).held, 100);
            g.set_limit(dir(Download), rate(1, 2));
            Ok(3)
        })
        .await
        .unwrap();
    assert_eq!(n, 3);
    assert_eq!(a.transfer(0, 100, Ok).await.unwrap(), 2);
    let start = Instant::now();
    assert_eq!(a.transfer(0, 100, Ok).await.unwrap(), 1);
    assert!(start.elapsed() >= Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn typed_in_memory_transport_consumes_only_the_granted_prefix() -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut e = Engine::default();
    let (id, down) = download(&mut e, Ed2k);
    e.verified(&down, 0..16).unwrap();
    let up = e.upload(id, 0..16).unwrap();
    let g = e.bandwidth();
    g.set_limit(dir(Upload), rate(4, 4));
    advance(Duration::from_secs(1)).await;
    let (mut source, mut sink) = tokio::io::duplex(32);
    // 非阻塞适配器只做一次 poll，绝不在持有许可时等 socket 变为可写。
    let sent = up
        .transfer(0, 16, |grant| {
            use std::{
                pin::Pin,
                task::{Context, Poll, Waker},
            };
            use tokio::io::AsyncWrite;
            let mut cx = Context::from_waker(Waker::noop());
            match Pin::new(&mut source).poll_write(&mut cx, &b"abcdefghijklmnop"[..grant]) {
                Poll::Ready(result) => result,
                Poll::Pending => Err(ErrorKind::WouldBlock.into()),
            }
        })
        .await?;
    source.shutdown().await?;
    let mut actual = Vec::new();
    sink.read_to_end(&mut actual).await?;
    assert_eq!(actual, b"abcd");
    assert_eq!(sent, 4);
    assert_eq!(e.snapshot(id).unwrap().uploaded, 4);
    Ok(())
}
