//! 回调失败、短写、越界回报和并发预留均应在所有层只结算一次。
use super::*;
use download_kernel::{PeerId, Share, SharePolicy};
use std::{
    pin::pin,
    task::{Context, Poll, Waker},
};

fn sharing(protocol: Protocol) -> (Engine, TaskId, Run) {
    let mut e = Engine::default();
    let (id, down) = download(&mut e, protocol);
    e.set_policy(id, SharePolicy::Ratio(1.try_into().unwrap()))
        .unwrap();
    e.verified(&down, 0..1000).unwrap();
    e.complete(&down).unwrap();
    let up = e.upload(id, 0..1000).unwrap();
    (e, id, up)
}

#[tokio::test(start_paused = true)]
async fn invalid_upload_count_cannot_refund_bytes_already_debited_to_share_ratio() {
    for protocol in [Bt, Ed2k] {
        let (e, id, up) = sharing(protocol);
        let peer = PeerId(7.try_into().unwrap());
        let bw = e.bandwidth();
        let cap = Scope::Peer(protocol, peer, Upload);
        bw.set_limit(cap, rate(1024, 1024));
        advance(Duration::from_secs(1)).await;
        let up = up.with_peer(peer);
        up.transfer(0, 997, Ok).await.unwrap();
        let err = up
            .transfer(0, 10, |n| {
                assert_eq!(n, 3);
                Ok(4)
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert_eq!(e.snapshot(id).unwrap().uploaded, 1000);
        assert!(up.is_cancelled());
        drop(up);
        assert_eq!(e.snapshot(id).unwrap().share, Share::TargetReached);
        for scope in [
            Scope::Combined,
            dir(Upload),
            Scope::Task(id, Upload),
            Scope::Protocol(protocol, Upload),
            cap,
        ] {
            let usage = bw.usage(scope);
            assert_eq!((usage.transferred, usage.held), (1000, 0));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn overreported_download_cannot_mint_tokens_or_cross_its_range() {
    let mut e = Engine::default();
    let (_, run) = download(&mut e, Http);
    let bw = e.bandwidth();
    bw.set_limit(Scope::Combined, rate(4, 4));
    advance(Duration::from_secs(1)).await;
    let err = run
        .transfer(998, 8, |n| {
            assert_eq!(n, 2);
            Ok(3)
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(run.transfer(0, 4, Ok).await.unwrap(), 2);
    let u = bw.usage(Scope::Combined);
    assert_eq!((u.transferred, u.held, u.refunded), (4, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn last_ratio_reservation_blocks_competitor_until_failed_write_is_released() {
    let (mut e, id, a) = sharing(Ed2k);
    let b = e.upload(id, 0..1000).unwrap();
    let bw = e.bandwidth();
    a.transfer(0, 995, Ok).await.unwrap();
    let err = a
        .transfer(0, 100, |n| {
            assert_eq!(n, 5);
            let mut other = pin!(b.transfer(0, 100, |_| panic!("分享额度已全部预留")));
            let Poll::Ready(r) = other.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!()
            };
            assert_eq!(r.unwrap_err().kind(), ErrorKind::WouldBlock);
            Err(ErrorKind::BrokenPipe.into())
        })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    assert_eq!(bw.usage(Scope::Combined).held, 0);
    assert_eq!(e.snapshot(id).unwrap().uploaded, 995);
    assert_eq!(b.transfer(0, 100, Ok).await.unwrap(), 5);
    assert_eq!(e.snapshot(id).unwrap().uploaded, 1000);
    assert!(a.is_cancelled() && b.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn blocked_peer_in_another_protocol_never_reserves_a_share_of_free_capacity() {
    let mut e = Engine::default();
    let (_, a) = download(&mut e, Bt);
    let (_, b) = download(&mut e, Ed2k);
    let bw = e.bandwidth();
    let p = PeerId(4.try_into().unwrap());
    let cap = Scope::Peer(Bt, p, Download);
    bw.set_limit(cap, Limit::Blocked);
    bw.set_limit(Scope::Combined, rate(1000, 1000));
    let waiting = tokio::spawn(async move { a.with_peer(p).transfer(0, 1000, Ok).await });
    yield_now().await;
    assert_eq!(bw.waiting(cap), 1);
    advance(Duration::from_secs(1)).await;
    assert_eq!(b.transfer(0, 1000, Ok).await.unwrap(), 1000);
    assert!(!waiting.is_finished());
    bw.set_limit(cap, Limit::Unlimited);
    advance(Duration::from_secs(1)).await;
    assert_eq!(waiting.await.unwrap().unwrap(), 1000);
    assert_eq!(bw.waiting(Scope::Combined), 0);
    assert_eq!(bw.usage(Scope::Combined).transferred, 2000);
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_blocked_upload_removes_all_waiters_without_charging_it() {
    let (mut e, id, up) = sharing(Bt);
    let bw = e.bandwidth();
    bw.set_limit(Scope::Combined, Limit::Blocked);
    let mut jobs = Vec::new();
    for _ in 0..32 {
        let up = up.clone();
        jobs.push(tokio::spawn(async move {
            up.transfer(0, 64, |_| panic!("禁用期间不能调用写入")).await
        }));
    }
    yield_now().await;
    assert_eq!(bw.waiting(dir(Upload)), 32);
    e.pause(id).unwrap();
    for j in jobs {
        assert_eq!(j.await.unwrap().unwrap_err().kind(), ErrorKind::Interrupted);
    }
    assert_eq!(e.snapshot(id).unwrap().uploaded, 0);
    assert_eq!(bw.waiting(Scope::Combined), 0);
    assert_eq!(bw.usage(Scope::Combined), Default::default());
}
