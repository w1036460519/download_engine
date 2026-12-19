//! 以单调时间和实际正文计数检查各层桶，控制帧不计入正文。
use super::*;

const PREFIX: u128 = (ed::PART + 2 * BLOCK) as u128;
const COMBINED: u64 = 80 * 1024;
const DOWN: u64 = 64 * 1024;
const UP: u64 = 48 * 1024;

// 在内核完成正文结算时取样，连接收尾、文件复核和关库不计入方向用时。
async fn measure(
    bw: &Bandwidth,
    scope: Scope,
    base: u128,
    expected: usize,
    limit: u64,
    start: Instant,
) -> Duration {
    wait_for("方向正文收发完成", || {
        let usage = bw.usage(scope);
        let elapsed = start.elapsed();
        let allowed = elapsed.as_nanos() * u128::from(limit) / 1_000_000_000;
        assert!(usage.transferred + usage.held - base <= allowed + 1);
        usage.transferred - base == expected as u128
    })
    .await;
    start.elapsed()
}

fn check_caps(bw: &Bandwidth, start: Instant) {
    for (scope, base, cap) in [
        (Scope::Combined, PREFIX, COMBINED),
        (Scope::Direction(Down), PREFIX, DOWN),
        (Scope::Direction(Upload), 0, UP),
    ] {
        // 计入已预扣、尚在校验文件的许可。切换前的合计桶最多保留 1 字节。
        let used = bw.usage(scope);
        let bytes = used.transferred + used.held - base;
        let allowed = start.elapsed().as_nanos() * u128::from(cap) / 1_000_000_000 + 1;
        assert!(
            bytes <= allowed,
            "{scope:?} 已分配 {bytes} 字节，上限 {allowed}"
        );
    }
}

async fn receive_bt(mut peer: Peer<BtError>) {
    // 上传与最后一片的 HAVE 在同一连接串行写出，两种顺序均合法。
    let mut payload = false;
    let mut have = false;
    for _ in 0..2 {
        let frame = bt::read(&mut peer.socket).await;
        if frame == [4, 0, 0, 0, 1] {
            have = true;
        } else {
            assert_eq!(frame, bt::piece(0, 0, &FIRST_BT));
            payload = true;
        }
    }
    assert!(have && payload);
    drop(peer.socket);
    peer.job.await.unwrap().unwrap();
}

async fn receive_ed(mut peer: Peer<Ed2kError>, root: ed::Hash) {
    let mut pos = 0;
    while pos < BLOCK {
        let (tag, code, data) = ed::read(&mut peer.socket).await;
        assert!(data.len() > 24 && data.len() - 24 <= BLOCK - pos);
        let n = data.len() - 24;
        assert_eq!(
            ed::packet(tag, code, &data),
            ed::response(root, pos as u32, &vec![b'E'; n])
        );
        pos += n;
    }
    peer.socket
        .write_all(&ed::packet(ed::BASE, 0x56, &[]))
        .await
        .unwrap();
    peer.job.await.unwrap().unwrap();
}

async fn hot_limits() {
    let f = Fixture::open(5).await;
    let mut c = f.start().await;
    for scope in [
        Scope::Protocol(Http, Down),
        Scope::Protocol(Bt, Down),
        Scope::Protocol(Ed2k, Down),
        Scope::Protocol(Bt, Upload),
        Scope::Protocol(Ed2k, Upload),
    ] {
        assert_eq!(f.bw.waiting(scope), 1);
    }
    assert_eq!(f.bw.waiting(Scope::Protocol(Http, Upload)), 0);
    let slow = Scope::Task(f.ed.id(), Down);
    f.bw.set_limit(slow, rate(1, 1));
    let start = Instant::now();
    f.bw.set_limit(Scope::Direction(Down), rate(DOWN, 4096));
    f.bw.set_limit(Scope::Direction(Upload), rate(UP, 4096));
    f.bw.set_limit(Scope::Combined, rate(COMBINED, 4096));
    // ED2K 下载暂时受单任务上限约束，其余四路应能合用全部可用速率。
    wait_for("其余四路正文完整收发", || {
        check_caps(&f.bw, start);
        f.bw.usage(Scope::Combined).transferred - f.bw.usage(slow).transferred
            == (6 * BLOCK) as u128
    })
    .await;
    assert!(f.bw.usage(slow).transferred < (ed::PART + BLOCK) as u128);
    let first = start.elapsed();
    let remaining = (ed::PART + BLOCK) as u128 - f.bw.usage(slow).transferred;
    let release = Instant::now();
    f.bw.set_limit(slow, Limit::Unlimited);
    assert_eq!(
        ed::read(&mut c.ed_down.socket).await,
        (ed::BASE, 0x56, vec![])
    );
    c.ed_down.job.await.unwrap().unwrap();
    check_caps(&f.bw, start);
    let elapsed = release.elapsed();
    assert!(remaining <= elapsed.as_nanos() * u128::from(DOWN) / 1_000_000_000 + 4096);
    println!(
        "[OK] 四路传输 65536 字节耗时 {first:?}，解除 ED2K 任务上限后剩余 {remaining} 字节耗时 {elapsed:?}"
    );
    finish(f, c.http, c.bt_down, c.bt_up, c.ed_up).await;
}

async fn finish(
    f: Fixture,
    http: Peer<HttpError>,
    mut bt_down: Peer<BtError>,
    bt_up: Peer<BtError>,
    ed_up: Peer<Ed2kError>,
) {
    http.job.await.unwrap().unwrap();
    assert_eq!(bt::read(&mut bt_down.socket).await, [4, 0, 0, 0, 1]);
    assert_eq!(bt::read(&mut bt_down.socket).await, [3]);
    drop(bt_down.socket);
    bt_down.job.await.unwrap().unwrap();
    tokio::join!(receive_bt(bt_up), receive_ed(ed_up, f.root));
    for (scope, expected) in [
        (Scope::Combined, PREFIX + (5 * BLOCK) as u128),
        (Scope::Direction(Down), PREFIX + (3 * BLOCK) as u128),
        (Scope::Direction(Upload), (2 * BLOCK) as u128),
        (Scope::Protocol(Http, Upload), 0),
        (Scope::Protocol(Http, Down), (2 * BLOCK) as u128),
        (Scope::Protocol(Bt, Down), (2 * BLOCK) as u128),
        (Scope::Protocol(Ed2k, Down), (ed::PART + BLOCK) as u128),
        (Scope::Protocol(Bt, Upload), BLOCK as u128),
        (Scope::Protocol(Ed2k, Upload), BLOCK as u128),
    ] {
        assert_eq!(f.bw.usage(scope).transferred, expected, "{scope:?}");
    }
    f.check_http_bt().await;
    for id in [f.ed.id(), f.bt.id()] {
        let task = f.h.snapshot(id).await.unwrap().task;
        assert_eq!(
            (task.download, task.share, task.uploaded),
            (Download::Completed, Share::Available, BLOCK as u128)
        );
    }
    let file = fs::read(f.dir.path().join("ed")).unwrap();
    assert!(file[..ed::PART].iter().all(|&b| b == b'E'));
    assert_eq!(&file[ed::PART..], LAST_ED);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_tcp_flows_share_limits_and_reuse_spare_capacity() {
    timeout(ed::TIME, hot_limits()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_flow_progresses_and_local_upload_throttling_is_not_peer_idle() {
    timeout(ed::TIME, async {
        let f = Fixture::open(5).await;
        let mut c = f.start_with_bt_idle(Duration::from_secs(1)).await;
        // 单个上传块至少需要 1.33 秒。两路上传必须在下载完成后继续，等待令牌不算对端空闲。
        let down = 24 * 1024;
        let up = 12 * 1024;
        let start = Instant::now();
        f.bw.set_limit(Scope::Direction(Down), rate(down, 1024));
        f.bw.set_limit(Scope::Direction(Upload), rate(up, 1024));
        f.bw.set_limit(Scope::Combined, rate(48 * 1024, 1024));
        wait_for("五路正文均有进展", || {
            [
                (Http, Down, BLOCK),
                (Bt, Down, BLOCK),
                (Ed2k, Down, ed::PART),
                (Bt, Upload, 0),
                (Ed2k, Upload, 0),
            ]
            .iter()
            .all(|&(p, d, n)| f.bw.usage(Scope::Protocol(p, d)).transferred > n as u128)
        })
        .await;
        assert_eq!(f.h.window_usage().requests, 5);
        let bw = f.bw.clone();
        let (received, sent, ()) = tokio::join!(
            measure(&bw, Scope::Direction(Down), PREFIX, 3 * BLOCK, down, start),
            measure(&bw, Scope::Direction(Upload), 0, 2 * BLOCK, up, start),
            async move {
                assert_eq!(
                    ed::read(&mut c.ed_down.socket).await,
                    (ed::BASE, 0x56, vec![])
                );
                c.ed_down.job.await.unwrap().unwrap();
                finish(f, c.http, c.bt_down, c.bt_up, c.ed_up).await;
            }
        );
        println!("[OK] 五路混跑下载 48 KiB 耗时 {received:?}，上传 32 KiB 耗时 {sent:?}");
    })
    .await
    .unwrap();
}
