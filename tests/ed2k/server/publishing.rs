//! 发布时按当前授权筛选，标签数量、文件数和偏移均由独立线格式断言。
use super::*;
use download_kernel::SharePolicy;

fn expected(hash: Hash, size: u64, mark: u8, name: &str) -> Vec<u8> {
    let mut body = hash.to_vec();
    body.extend([mark; 6]);
    let large = size > 4_290_048_000;
    body.extend([if large { 3 } else { 2 }, 0, 0, 0]);
    body.extend([2, 1, 0, 1, name.len() as u8, 0]);
    body.extend(name.as_bytes());
    body.extend([3, 1, 0, 2]);
    body.extend((size as u32).to_le_bytes());
    if large {
        body.extend([3, 1, 0, 0x3a]);
        body.extend(((size >> 32) as u32).to_le_bytes());
    }
    body
}

async fn offered(s: &mut TcpStream, items: &[Vec<u8>]) {
    let mut body = (items.len() as u32).to_le_bytes().to_vec();
    for item in items {
        body.extend(item);
    }
    assert_eq!(read(s).await, (BASE, 0x15, body));
}

#[tokio::test]
async fn completed_file_republish_obeys_policy_pause_and_per_server_interval() {
    let f = Fixture::new().await;
    let data = b"share";
    let task = seed(&f, data).await;
    command(&f, Command::Sharing(task.id(), false)).await;
    let l = listen().await;
    let client = Client::start(&f.h, settings(&l)).await.unwrap();
    let t = client.track(&task, local()).await.unwrap();
    let mut s = authorized(&l, &client, 0x11).await;
    quiet(&mut s).await;
    command(&f, Command::Sharing(task.id(), true)).await;
    let record = expected(digest(data), 5, 0xfb, "file.bin");
    offered(&mut s, std::slice::from_ref(&record)).await;
    assert_eq!(t.report().unwrap().published, Some(Publication::Complete));
    command(&f, Command::Pause(Target::Task(task.id()))).await;
    assert_eq!(t.report().unwrap().published, None);
    command(&f, Command::Resume(Target::Task(task.id()))).await;
    f.h.management().prepare_task(task.id()).await.unwrap();
    quiet(&mut s).await;
    drop(s);
    wait(&client, |s| matches!(s, State::Waiting { .. })).await;
    elapse(16).await;
    let mut s = authorized(&l, &client, 0x11).await;
    quiet(&mut s).await;
    elapse(60).await;
    offered(&mut s, &[record]).await;
    command(
        &f,
        Command::Policy(task.id(), SharePolicy::StopOnCompletion),
    )
    .await;
    assert_eq!(t.report().unwrap().published, None);
    elapse(65).await;
    quiet(&mut s).await;
    client.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn large_query_requires_capability_and_uses_zero_plus_64_bit_size() {
    let f = Fixture::new().await;
    let size = (1u64 << 32) + 13;
    let hash = [3; 16];
    let task = f.add(&url(size, hash)).await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let t = c.track(&task, local()).await.unwrap();
    let mut s = authorized(&l, &c, 0).await;
    assert!(t.report().unwrap().unsupported_size);
    quiet(&mut s).await;
    let mut change = 42u32.to_le_bytes().to_vec();
    change.extend(0x100u32.to_le_bytes());
    s.write_all(&packet(BASE, 0x40, &change)).await.unwrap();
    let mut body = hash.to_vec();
    body.extend([0; 4]);
    body.extend(size.to_le_bytes());
    assert_eq!(read(&mut s).await, (BASE, 0x19, body));
    assert!(!t.report().unwrap().unsupported_size);
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn malformed_count_cannot_install_a_partial_candidate_list() {
    let f = Fixture::new().await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let task = f.small(b"one").await;
    let t = c.track(&task, local()).await.unwrap();
    let mut s = authorized(&l, &c, 0).await;
    query(&mut s, digest(b"one"), 3).await;
    let mut bad = found(digest(b"one"), &[([127, 0, 0, 1], 1234)]);
    bad[22] = 255;
    s.write_all(&bad).await.unwrap();
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Wire,
                ..
            }
        )
    })
    .await;
    assert!(t.report().unwrap().peers.is_empty());
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn filtered_batch_count_matches_and_large_partial_uses_two_size_tags() {
    let f = Fixture::new().await;
    let (large, hash, first) = blocks::verified_high_tail(&f).await;
    let data = b"ready";
    let root = digest(data);
    let small = Link::parse(&url(5, root))
        .unwrap()
        .add(&f.h, f.dir.path().join("ready"), false)
        .await
        .unwrap();
    let (mut p, job) = start(&small, root).await;
    assert_eq!(read(&mut p).await.1, 0x47);
    p.write_all(&response(root, 0, data)).await.unwrap();
    assert_eq!(read(&mut p).await.1, 0x56);
    job.await.unwrap().unwrap();
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let a = c.track(&large, local()).await.unwrap();
    let b = c.track(&small, local()).await.unwrap();
    let mut s = authorized(&l, &c, 1).await;
    offered(&mut s, &[expected(root, 5, 0xfb, "file.bin")]).await;
    assert_eq!(b.report().unwrap().published, Some(Publication::Complete));
    assert!(a.report().unwrap().unsupported_size);
    quiet(&mut s).await;
    let mut change = 42u32.to_le_bytes().to_vec();
    change.extend(0x101u32.to_le_bytes());
    s.write_all(&packet(BASE, 0x40, &change)).await.unwrap();
    assert_eq!(read(&mut s).await.1, 0x19);
    elapse(61).await;
    offered(&mut s, &[expected(hash, first + 3, 0xfc, "file.bin")]).await;
    assert_eq!(a.report().unwrap().published, Some(Publication::Partial));
    command(&f, Command::Sharing(large.id(), false)).await;
    assert_eq!(a.report().unwrap().published, None);
    assert_eq!(b.report().unwrap().published, Some(Publication::Complete));
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn queued_offer_is_cancelled_without_delaying_reads_or_charging_the_file() {
    use download_kernel::ControlBudget;
    let f = Fixture::new().await;
    let task = seed(&f, b"queued").await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = authorized(&l, &c, 0x11).await;
    let bw = f.h.bandwidth();
    let mut budget = ControlBudget {
        bytes_per_second: 1.try_into().unwrap(),
        burst_bytes: 128.try_into().unwrap(),
        messages_per_second: 100.try_into().unwrap(),
        burst_messages: 10.try_into().unwrap(),
        max_message: 128.try_into().unwrap(),
        max_waiters: 4.try_into().unwrap(),
    };
    time::sleep(Duration::from_millis(2)).await;
    bw.set_control(Upload, budget).unwrap();
    bw.control_message(
        Upload,
        128,
        &tokio_util::sync::CancellationToken::new(),
        || Ok(()),
    )
    .await
    .unwrap();
    let before = bw.control_usage(Upload).bytes.transferred;
    let t = c.track(&task, local()).await.unwrap();
    timeout(common::TIME, async {
        while bw.control_usage(Upload).waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    s.write_all(&packet(BASE, 0x34, &[2; 8])).await.unwrap();
    wait(
        &c,
        |s| matches!(s, State::Online(session) if session.statistics.is_some()),
    )
    .await;
    command(&f, Command::Sharing(task.id(), false)).await;
    timeout(common::TIME, async {
        while bw.control_usage(Upload).waiting != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    budget.bytes_per_second = 1_000_000.try_into().unwrap();
    bw.set_control(Upload, budget).unwrap();
    quiet(&mut s).await;
    assert_eq!(bw.control_usage(Upload).bytes.transferred, before);
    assert_eq!(t.report().unwrap().published, None);
    command(&f, Command::Sharing(task.id(), true)).await;
    offered(&mut s, &[expected(digest(b"queued"), 6, 0xfb, "file.bin")]).await;
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn rejection_withdraws_sent_mark_without_login_loop_or_immediate_republish() {
    let f = Fixture::new().await;
    let t = seed(&f, b"verified").await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let tracking = c.track(&t, local()).await.unwrap();
    let mut s = authorized(&l, &c, 0).await;
    let record = expected(digest(b"verified"), 8, 0, "file.bin");
    offered(&mut s, std::slice::from_ref(&record)).await;
    let before = tracking.report().unwrap();
    assert_eq!(before.published, Some(Publication::Complete));
    s.write_all(&packet(BASE, 5, &[])).await.unwrap();
    let after = report(&tracking, |r| r.published.is_none()).await;
    assert_eq!(before.generation, after.generation);
    quiet(&mut s).await;
    elapse(61).await;
    offered(&mut s, &[record]).await;
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn reaching_three_times_upload_withdraws_publication_without_stopping_server() {
    let f = Fixture::new().await;
    let task = seed(&f, b"data").await;
    let root = digest(b"data");
    command(
        &f,
        Command::Policy(task.id(), SharePolicy::Ratio(3.try_into().unwrap())),
    )
    .await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let tracking = c.track(&task, local()).await.unwrap();
    let mut server = authorized(&l, &c, 1).await;
    offered(&mut server, &[expected(root, 4, 0xfb, "file.bin")]).await;
    let (mut peer, job) = inbound(&task).await;
    peer.write_all(&packet(BASE, 0x54, &root)).await.unwrap();
    assert_eq!(read(&mut peer).await.1, 0x60);
    assert_eq!(read(&mut peer).await.1, 0x55);
    for _ in 0..3 {
        peer.write_all(&packet(BASE, 0x47, &ranges(root, 0, 4)))
            .await
            .unwrap();
        let (p, op, bytes) = read(&mut peer).await;
        assert_eq!(packet(p, op, &bytes), response(root, 0, b"data"));
    }
    timeout(common::TIME, job).await.unwrap().unwrap().unwrap();
    let state = f.h.snapshot(task.id()).await.unwrap().task;
    assert_eq!((state.share, state.uploaded), (Share::TargetReached, 12));
    report(&tracking, |r| r.published.is_none()).await;
    elapse(65).await;
    quiet(&mut server).await;
    assert!(matches!(c.snapshot(), State::Online(_)));
    c.shutdown().await;
    f.close().await;
}
