//! 控制报文测试使用虚拟时钟，正文被禁用时仍须遵守独立的双向预算。
use download_kernel::{ControlBudget, Direction::*, Engine, Error, Limit, Scope};
use std::{io::ErrorKind, time::Duration};
use tokio::{
    task::yield_now,
    time::{Instant, advance},
};
use tokio_util::sync::CancellationToken;

fn budget() -> ControlBudget {
    ControlBudget {
        bytes_per_second: 10.try_into().unwrap(),
        burst_bytes: 10.try_into().unwrap(),
        messages_per_second: 2.try_into().unwrap(),
        burst_messages: 2.try_into().unwrap(),
        max_message: 10.try_into().unwrap(),
        max_waiters: 2.try_into().unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn both_permissions_are_required_and_directions_are_independent() {
    let e = Engine::default();
    let g = e.bandwidth();
    let token = CancellationToken::new();
    g.set_limit(Scope::Combined, Limit::Blocked);
    let err = g
        .control_message(Upload, 1, &token, || panic!())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    for d in [Upload, Download] {
        g.set_control(d, budget()).unwrap();
    }
    for size in [0, 11, usize::MAX] {
        assert_eq!(
            g.control_message(Upload, size, &token, || panic!())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
    let start = Instant::now();
    g.control_message(Upload, 10, &token, || Ok(()))
        .await
        .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
    let instant = Instant::now();
    for _ in 0..2 {
        g.control_message(Download, 1, &token, || Ok(()))
            .await
            .unwrap();
    }
    assert_eq!(Instant::now(), instant);
    g.control_message(Download, 1, &token, || Ok(()))
        .await
        .unwrap();
    assert!(instant.elapsed() >= Duration::from_millis(500));
    assert_eq!(g.control_usage(Upload).bytes.transferred, 10);
    assert_eq!(g.control_usage(Download).messages.transferred, 3);
    assert_eq!(g.usage(Scope::Combined).transferred, 0);
}

#[tokio::test(start_paused = true)]
async fn atomic_message_refunds_on_error_and_observes_config_changes() {
    let e = Engine::default();
    let g = e.bandwidth();
    g.set_control(Upload, budget()).unwrap();
    let token = CancellationToken::new();
    advance(Duration::from_secs(1)).await;
    let instant = Instant::now();
    let err = g
        .control_message(Upload, 10, &token, || {
            assert_eq!(g.control_usage(Upload).bytes.held, 10);
            assert_eq!(g.control_usage(Upload).messages.held, 1);
            Err(ErrorKind::WouldBlock.into())
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::WouldBlock);
    g.control_message(Upload, 10, &token, || Ok(()))
        .await
        .unwrap();
    assert_eq!(instant, Instant::now());
    let stats = g.control_usage(Upload);
    assert_eq!((stats.bytes.refunded, stats.messages.refunded), (10, 1));
    assert_eq!((stats.bytes.held, stats.messages.held), (0, 0));
    let waiting = g.clone();
    let join = tokio::spawn(async move {
        waiting
            .control_message(Upload, 10, &token, || panic!())
            .await
    });
    yield_now().await;
    assert_eq!(g.control_usage(Upload).waiting, 1);
    let mut b = budget();
    b.burst_bytes = 2.try_into().unwrap();
    assert_eq!(g.set_control(Upload, b), Err(Error::InvalidInput));
    b.max_message = b.burst_bytes;
    g.set_control(Upload, b).unwrap();
    assert_eq!(
        join.await.unwrap().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(g.control_usage(Upload).waiting, 0);
}

#[tokio::test(start_paused = true)]
async fn cancelled_head_wakes_successor_and_saturation_never_borrows_credits() {
    let g = Engine::default().bandwidth();
    g.set_control(Download, budget()).unwrap();
    let token = CancellationToken::new();
    let first = token.child_token();
    let front = {
        let g = g.clone();
        let first = first.clone();
        tokio::spawn(async move { g.control_message(Download, 10, &first, || panic!()).await })
    };
    yield_now().await;
    let next = {
        let g = g.clone();
        let token = token.clone();
        tokio::spawn(async move { g.control_message(Download, 2, &token, || Ok(())).await })
    };
    yield_now().await;
    advance(Duration::from_millis(500)).await;
    assert_eq!(g.control_usage(Download).waiting, 2);
    assert_eq!(
        g.control_message(Download, 1, &token, || panic!())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(g.control_usage(Download).bytes.held, 0);
    let start = Instant::now();
    first.cancel();
    assert_eq!(
        front.await.unwrap().unwrap_err().kind(),
        ErrorKind::Interrupted
    );
    next.await.unwrap().unwrap();
    assert_eq!(Instant::now(), start);
    assert_eq!(g.control_usage(Download).waiting, 0);
}
