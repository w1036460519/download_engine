//! 用实际种子、文件选择和任务句柄检查领片、归还与改选。
use super::*;
use crate::{
    controller::{Config, Slots},
    transfer::WindowConfig,
};
use sha1::Digest;
use tempfile::TempDir;

pub(super) async fn open(dir: &TempDir) -> (EngineHandle, tokio::task::JoinHandle<()>) {
    let config = Config {
        slots: Slots {
            downloads: 1,
            uploads: 1,
        },
        windows: WindowConfig {
            requests: 2,
            task_requests: 1,
            bytes: 256,
            disk_jobs: 1,
            disk_high: 128,
            disk_low: 32,
        },
        queue_capacity: 1.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    EngineHandle::open(config, dir.path().join("kernel.db"))
        .await
        .unwrap()
}

// 四片依次为 abcd、efgh、i 加三个零、jk。第二片跨三个真实文件，中间的 f 未选。
async fn task(h: &EngineHandle, dir: &TempDir) -> Task {
    let mut raw = concat!(
        "d4:infod5:filesl",
        "d6:lengthi5e4:pathl1:aee",
        "d6:lengthi0e4:pathl1:zee",
        "d6:lengthi1e4:pathl1:bee",
        "d6:lengthi3e4:pathl1:cee",
        "d4:attr1:p6:lengthi3ee",
        "d6:lengthi2e4:pathl1:dee",
        "e4:name1:x12:piece lengthi4e6:pieces80:"
    )
    .as_bytes()
    .to_vec();
    for bytes in b"abcdefghi\0\0\0jk".chunks(4) {
        raw.extend_from_slice(&sha1::Sha1::digest(bytes));
    }
    raw.extend_from_slice(b"ee");
    let selected = |name: &str, length| Entry::Selected {
        path: dir.path().join(name),
        length,
        share: true,
    };
    let entries = vec![
        selected("a", 5),
        selected("z", 0),
        Entry::Skip(1),
        selected("c", 3),
        Entry::Padding(3),
        selected("d", 2),
    ];
    Torrent::parse(&raw)
        .unwrap()
        .add(h, entries, false)
        .await
        .unwrap()
}

fn offered(index: u32) -> Bits {
    let mut bits = Bits::new(4);
    bits.set(index);
    bits
}

fn mapping(res: &Reservation) -> Vec<(usize, u32, u32, bool)> {
    let map = res.shared.map.lock().unwrap();
    res.piece
        .lock()
        .unwrap()
        .segments
        .iter()
        .map(|s| {
            (
                s.file_index as usize,
                (res.shared.meta.files[s.file_index as usize].span.start + s.offset - res.offset)
                    as u32,
                s.length,
                map.files[s.file_index as usize].selected,
            )
        })
        .collect()
}

#[tokio::test]
async fn claimed_piece_maps_real_bytes_and_publishes_only_shareable_pieces() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let task = task(&h, &dir).await;
    assert_eq!(task.left(), 11);
    // 总大小包含未选文件，排除虚拟填充。只有实际选择的文件计入用户进度分母。
    assert_eq!(
        h.snapshot(task.id()).await.unwrap().task.selected_size,
        Some(10)
    );
    let mut cross = task.claim(&offered(1), 0).unwrap();
    assert_eq!((cross.index, cross.offset, cross.length), (1, 4, 4));
    assert!(cross.is_cross_file());
    assert_eq!(cross.piece.lock().unwrap().segments[0].offset, 4);
    assert_eq!(
        mapping(&cross),
        [(0, 0, 1, true), (2, 1, 1, false), (3, 2, 2, true)]
    );
    assert_eq!(cross.planned_range(), Some(4..5));
    assert_eq!(cross.planned_range(), Some(4..5)); // 请求尚未发出，重试规划不能跳块。
    queue_next(&mut cross);
    assert!(cross.planned().is_none());
    let second = task.claim(&offered(1), 1).unwrap();
    assert_eq!(second.planned_range(), Some(5..6));
    let third = task.claim(&offered(1), 2).unwrap();
    assert_eq!(third.planned_range(), Some(6..8));
    drop((second, third));
    let changes = task.changes();
    drop(cross);
    assert!(changes.has_changed().unwrap());
    let retry = task.claim(&offered(1), 0).unwrap();
    assert_eq!(retry.planned_range(), Some(4..5));
    assert!(!retry.verified());
    assert!(task.claim(&offered(1), 0).is_none());
    assert_eq!((task.left(), task.publication_count()), (7, 0));

    // 虚拟填充参与摘要，但不向对端请求，也不计入真实文件数或 Tracker 的 left。
    let mut padded = task.claim(&offered(2), 0).unwrap();
    assert!(!padded.is_cross_file());
    assert_eq!(mapping(&padded), [(3, 0, 1, true)]);
    assert_eq!(padded.planned_range(), Some(8..9));
    queue_next(&mut padded);
    assert_eq!(padded.planned_range(), None);
    assert_eq!(padded.unit().unwrap().range, 8..12);
    assert!(!padded.verified());
    assert_eq!(task.left(), 6);

    let tail = task.claim(&offered(3), 0).unwrap();
    assert_eq!((tail.offset, tail.length), (12, 2));
    assert_eq!(mapping(&tail), [(5, 0, 2, true)]);
    assert_eq!(tail.planned_range(), Some(12..14));
    assert!(!tail.verified());
    let first = task.claim(&offered(0), 0).unwrap();
    assert_eq!(mapping(&first), [(0, 0, 4, true)]);
    assert!(first.verified());
    assert_eq!(task.left(), 0);
    let mut published = Vec::new();
    task.publications(0..task.publication_count(), &mut published)
        .unwrap();
    assert_eq!(published, [2, 3, 0]);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn stale_claim_cannot_verify_or_release_the_new_claim_after_reselection() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let task = task(&h, &dir).await;
    let remote = offered(1);
    let old = task.claim(&remote, 0).unwrap();
    assert!(!mapping(&old)[1].3);
    let outputs = ["a", "z", "b", "c", "d"]
        .into_iter()
        .map(|name| Some(dir.path().join(name)))
        .collect();
    h.management()
        .submit(Command::SelectBt {
            task: task.id(),
            expected: None,
            outputs,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let current = task.claim(&remote, 0).unwrap();
    assert!(mapping(&current).iter().all(|s| s.3));
    // 旧回执和随后的 Drop 都不能改变新一轮中正被占用的同一片。
    assert!(!old.verified());
    assert_eq!(task.claim(&remote, 1).unwrap().planned_range(), Some(5..6));
    assert_eq!((task.left(), task.publication_count()), (11, 0));
    assert!(!current.verified());
    assert_eq!((task.left(), task.publication_count()), (7, 1));
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

impl Reservation {
    fn planned_range(&self) -> Option<Range<u64>> {
        self.planned().map(|b| b.range(&self.shared.meta).unwrap())
    }
}
fn queue_next(piece: &mut Arc<Reservation>) {
    let r = Arc::get_mut(piece).unwrap();
    r.sent(r.planned().unwrap(), None);
}

#[tokio::test]
async fn concurrent_owners_release_only_their_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    let remote = offered(1);
    t.announce(&remote, 1, None);
    t.announce(&remote, 2, Some(1));
    t.announce(&remote, 1, None);
    let entry = t.shared.pieces.lock().unwrap()[&1].clone();
    assert!(entry.lock().unwrap().blocks.is_empty());
    assert_eq!(entry.lock().unwrap().peers, [1, 2]);
    let a = t.claim(&remote, 1).unwrap();
    let mut b = t.claim(&remote, 2).unwrap();
    assert!(Arc::ptr_eq(&a.piece, &b.piece));
    assert_eq!(a.planned_range(), Some(4..5));
    assert_eq!(b.planned_range(), Some(5..6));
    queue_next(&mut b);
    assert!(!Arc::get_mut(&mut b).unwrap().written().unwrap());
    let last = t.claim(&remote, 3).unwrap();
    assert_eq!(last.planned_range(), Some(6..8));
    drop(a);
    let c = t.claim(&remote, 3).unwrap();
    assert_eq!(c.planned_range(), Some(4..5));
    drop((b, last));
    assert_eq!(t.claim(&remote, 4).unwrap().planned_range(), Some(6..8));
    drop(c);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn failed_round_resets_all_blocks_and_delays_every_claimant() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    let remote = offered(1);
    let first = t.source_id(([127, 0, 0, 1], 6881).into(), None);
    let second = t.source_id(([127, 0, 0, 1], 6882).into(), None);
    let third = t.source_id(([127, 0, 0, 1], 6883).into(), None);
    let a = t.claim(&remote, first).unwrap();
    drop(a);
    let b = t.claim(&remote, second).unwrap();
    let now = Instant::now();
    b.failed_check();
    for id in [first, second] {
        let until = t.delayed(id).unwrap();
        assert!(
            until >= now + Duration::from_secs(60)
                && until <= Instant::now() + Duration::from_secs(180)
        );
        assert!(t.claim(&remote, id).is_none());
    }
    assert!(b.piece.lock().unwrap().claimed_peers.is_empty());
    assert!(b.piece.lock().unwrap().bitmap.is_empty());
    assert_eq!(t.claim(&remote, third).unwrap().planned_range(), Some(4..5));
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[test]
fn out_of_order_bitmap_has_one_final_owner() {
    for size in [1, 63, 64, 65, 129] {
        let mut p = Piece::new(vec![FileRange {
            file_index: 0,
            offset: 0,
            length: size,
        }]);
        p.init(1, false, |_| 0);
        let mut blocks = (0..size)
            .map(|id| p.take(0, id).unwrap())
            .collect::<Vec<_>>();
        assert!(p.take(0, 555).is_none());
        while let Some(b) = blocks.pop() {
            assert_eq!(p.accept(b).unwrap(), blocks.is_empty());
            assert!(p.accept(b).is_err());
        }
        assert_eq!(p.state, State::Verifying);
    }
}
#[tokio::test(start_paused = true)]
async fn one_inflight_request_owns_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    let mut reservation = t.claim(&offered(1), 0).unwrap();
    let piece = Arc::get_mut(&mut reservation).unwrap();
    let idle = Duration::from_secs(30);
    assert_eq!(piece.stall_deadline(idle), None);
    tokio::time::advance(Duration::from_secs(5)).await;
    let first = Instant::now();
    let block = piece.planned().unwrap();
    piece.sent(block, None);
    assert_eq!(piece.planned(), None);
    assert_eq!(
        piece.stall_deadline(idle),
        Some(first + Duration::from_secs(30))
    );
    assert_eq!(
        piece.stall_deadline(Duration::from_secs(60)),
        Some(first + Duration::from_secs(60))
    );
    piece.written().unwrap();
    assert_eq!(piece.stall_deadline(idle), None);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn transient_writes_retry_without_another_claim_and_fatal_errors_stop() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    let lease = h.download_ready(t.id()).await.unwrap();
    let piece = t.claim(&offered(1), 1).unwrap();
    let mut results = [Err(Error::Busy), Err(Error::TimedOut), Ok(())].into_iter();
    let before = Instant::now();
    piece
        .schedule_write(&lease, || std::future::ready(results.next().unwrap()))
        .await
        .unwrap();
    assert!(before.elapsed() >= Duration::from_secs(2));
    assert_eq!(piece.piece.lock().unwrap().claimed_peers, [1]);
    assert_eq!(
        piece
            .schedule_write(&lease, || std::future::ready(Err(Error::FileChanged)))
            .await,
        Err(BtError::Kernel(Error::FileChanged))
    );
    drop(lease);
    drop(piece);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn resource_recheck_depends_only_on_missing_pieces() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    t.shared.map.lock().unwrap().verify(0);
    for remote in [Bits::new(4), offered(0)] {
        let before = Instant::now();
        let mut wait = None;
        assert!(!t.interested(&remote, &mut wait));
        let (until, generation) = wait.unwrap();
        assert!(until >= before + Duration::from_secs(50));
        assert!(until <= Instant::now() + Duration::from_secs(70));
        assert!(!t.interested(&remote, &mut wait));
        assert_eq!(wait.unwrap().0, until);
        // 模拟定时到期和文件改选。两者均须能越过旧的等待状态。
        wait = Some((before, generation));
        assert!(t.interested(&offered(3), &mut wait));
        assert!(wait.is_none());
        wait = Some((until, generation.wrapping_sub(1)));
        assert!(t.interested(&offered(3), &mut wait));
        assert!(wait.is_none());
    }
    let remote = offered(3);
    let held = t.claim(&remote, 1).unwrap();
    let mut wait = None;
    assert!(t.interested(&remote, &mut wait));
    assert!(t.claim(&remote, 2).is_none());
    drop(held);
    assert!(t.claim(&remote, 2).is_some());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn forgotten_claimant_and_pex_snapshot_do_not_target_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let t = task(&h, &dir).await;
    let addr = ([127, 0, 0, 1], 6881).into();
    let old = crate::bt::resume::PeerRuntime::new(5, addr);
    let weak = Arc::downgrade(&old);
    let id = t.source_id(addr, Some(&old));
    let block = t.claim(&offered(1), id).unwrap();
    drop(old);
    t.forget_peer(id);
    assert!(weak.upgrade().is_none());
    let new = crate::bt::resume::PeerRuntime::new(6, addr);
    t.source_id(addr, Some(&new));
    block.failed_check();
    t.defer_peer(id, Duration::from_secs(60));
    assert!(t.delayed(id).is_none() && new.next().is_none());
    assert!(t.source_addresses(&[id]).is_empty());
    assert_eq!(t.source_addresses(&[id, new.id]), [addr]);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
