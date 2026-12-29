use super::*;
use download_kernel::{Limit, SharePolicy};

#[tokio::test]
async fn one_stream_limit_finishes_download_then_allows_a_separate_seed_connection() {
    let f = Fixture::new().await;
    let mut limits = common::limits();
    limits.streams_per_connection = 1;
    f.h.network()
        .configure(limits, download_kernel::network::Policy::default())
        .unwrap();
    let task = f.task(b"abcdefgh", 4).await;
    let (mut s, job) = outbound(&task).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    assert_eq!(f.h.network().usage().streams, 1);
    send(&mut s, &piece(1, 0, b"efgh")).await;
    job.await.unwrap().unwrap();
    assert_eq!(
        f.h.snapshot(task.id()).await.unwrap().task.download,
        Download::Completed
    );
    let (mut other, job) = outbound(&task).await;
    assert_eq!(read(&mut other).await, [5, 0xc0]);
    send(&mut other, &[2]).await;
    assert_eq!(read(&mut other).await, [1]);
    send(&mut other, &request(6, 0, 0, 4)).await;
    assert_eq!(read(&mut other).await, piece(0, 0, b"abcd"));
    drop(other);
    job.await.unwrap().unwrap();
    f.close().await;
}

#[tokio::test]
async fn explicit_download_block_does_not_issue_requests_and_hot_release_needs_no_redial() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Direction(Down), Limit::Blocked);
    let (mut s, job) = outbound(&t).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    send(&mut s, &[5, 0x80]).await;
    send(&mut s, &[1]).await;
    timeout(TIME, async {
        while bw.control_usage(Down).messages.transferred < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.h.window_usage().bytes, 0);
    assert_eq!(f.h.active().await.unwrap().downloads, 0);
    assert_eq!(bw.control_usage(Upload).messages.transferred, 2);
    bw.set_limit(Scope::Direction(Down), Limit::Unlimited);
    assert_eq!(read(&mut s).await, [2]);
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    bw.set_limit(Scope::Combined, Limit::Blocked);
    send(&mut s, &piece(0, 0, b"abcd")).await;
    timeout(TIME, async {
        while bw.control_usage(Down).messages.transferred < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 0);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.written, 0);
    bw.set_limit(Scope::Combined, Limit::Unlimited);
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 4);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_peers_claim_distinct_pieces_both_continue_uploading_after_completion() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut a, j1) = outbound(&t).await;
    start(&mut a, 0xc0, 0).await;
    assert_eq!(read(&mut a).await, request(6, 0, 0, 4));
    let duplicate = f.task(b"abcdefgh", 4).await;
    let (mut b, j2) = outbound(&duplicate).await;
    start(&mut b, 0xc0, 0).await;
    assert_eq!(read(&mut b).await, request(6, 1, 0, 4));
    send(&mut a, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut a).await, [4, 0, 0, 0, 0]);
    expect_quiet(&a).await;
    assert_eq!(read(&mut b).await, [4, 0, 0, 0, 0]);
    assert_eq!(f.h.network().usage().streams, 4);
    send(&mut b, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut b).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut b).await, [3]);
    assert_eq!(read(&mut a).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut a).await, [3]);
    for peer in [&mut a, &mut b] {
        send(peer, &[2]).await;
        assert_eq!(read(peer).await, [1]);
        send(peer, &request(6, 1, 0, 4)).await;
        assert_eq!(read(peer).await, piece(1, 0, b"efgh"));
    }
    drop((a, b));
    j1.await.unwrap().unwrap();
    j2.await.unwrap().unwrap();
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.uploaded, 8);
    f.close().await;
}

#[tokio::test]
async fn manual_share_switch_and_upload_limit_only_choke_the_upload_direction() {
    let f = Fixture::new().await;
    let t = f.task(b"abcdefgh", 4).await;
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0xc0, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &[2]).await;
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [1]);
    assert_eq!(read(&mut s).await, request(6, 1, 0, 4));
    for on in [false, true] {
        let op = f.h.submit(Command::Sharing(t.id(), on)).await.unwrap();
        timeout(TIME, op.wait()).await.unwrap().unwrap();
        assert_eq!(read(&mut s).await, [u8::from(on)]);
        assert_eq!(f.h.window_usage().bytes, 4);
    }
    let bw = f.h.bandwidth();
    bw.set_limit(Scope::Task(t.id(), Upload), Limit::Blocked);
    assert_eq!(read(&mut s).await, [0]);
    bw.set_limit(Scope::Task(t.id(), Upload), Limit::Unlimited);
    assert_eq!(read(&mut s).await, [1]);
    send(&mut s, &piece(1, 0, b"efgh")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
    assert_eq!(read(&mut s).await, [3]);
    drop(s);
    job.await.unwrap().unwrap();
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.download,
        Download::Completed
    );
    f.close().await;
}

#[tokio::test]
async fn configured_three_times_ratio_stops_exactly_at_target() {
    let f = Fixture::new().await;
    let t = f.task(b"abcd", 4).await;
    f.h.submit(Command::Policy(
        t.id(),
        SharePolicy::Ratio(3.try_into().unwrap()),
    ))
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    let (mut s, job) = outbound(&t).await;
    start(&mut s, 0x80, 0).await;
    assert_eq!(read(&mut s).await, request(6, 0, 0, 4));
    send(&mut s, &piece(0, 0, b"abcd")).await;
    assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
    assert_eq!(read(&mut s).await, [3]);
    send(&mut s, &[2]).await;
    assert_eq!(read(&mut s).await, [1]);
    for _ in 0..3 {
        send(&mut s, &request(6, 0, 0, 4)).await;
        assert_eq!(read(&mut s).await, piece(0, 0, b"abcd"));
    }
    assert_eq!(
        timeout(TIME, s.read(&mut [0; 1])).await.unwrap().unwrap(),
        0
    );
    job.await.unwrap().unwrap();
    let state = f.h.snapshot(t.id()).await.unwrap().task;
    assert_eq!((state.share, state.uploaded), (Share::TargetReached, 12));
    f.close().await;
}
