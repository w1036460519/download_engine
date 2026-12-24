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

fn mapping(piece: &Piece) -> Vec<(usize, u32, u32, bool)> {
    piece
        .segments
        .iter()
        .map(|s| (s.file_index, s.piece_offset, s.length, s.selected))
        .collect()
}

#[tokio::test]
async fn claimed_piece_maps_real_bytes_and_publishes_only_shareable_pieces() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let task = task(&h, &dir).await;
    assert_eq!(task.left(), 11);
    // 总大小包含未选文件，排除虚拟填充。只有实际选择的文件计入用户进度分母。
    let metrics = h.management().task_metrics(task.id()).await.unwrap();
    assert_eq!(
        (metrics.total_size, metrics.selected_size),
        (Some(11), Some(10))
    );
    let mut cross = task.claim(&offered(1), &mut 0).unwrap();
    assert_eq!((cross.index, cross.offset, cross.length), (1, 4, 4));
    assert!(cross.is_cross_file());
    assert_eq!(
        mapping(&cross),
        [(0, 0, 1, true), (2, 1, 1, false), (3, 2, 2, true)]
    );
    assert_eq!(cross.next(16384), Some(4..5));
    assert_eq!(cross.next(16384), Some(4..5)); // 请求尚未发出，重试规划不能跳块。
    queue_next(&mut cross);
    assert_eq!(cross.next(16384), Some(5..6));
    queue_next(&mut cross);
    assert_eq!(cross.next(16384), Some(6..8));
    let changes = task.changes();
    drop(cross);
    assert!(changes.has_changed().unwrap());
    let retry = task.claim(&offered(1), &mut 0).unwrap();
    assert_eq!(retry.next(16384), Some(4..5));
    assert!(!retry.verified());
    assert!(task.claim(&offered(1), &mut 0).is_none());
    assert_eq!((task.left(), task.publication_count()), (7, 0));

    // 虚拟填充参与摘要，但不向对端请求，也不计入真实文件数或 Tracker 的 left。
    let mut padded = task.claim(&offered(2), &mut 0).unwrap();
    assert!(!padded.is_cross_file());
    assert_eq!(mapping(&padded), [(3, 0, 1, true)]);
    assert_eq!(padded.next(16384), Some(8..9));
    queue_next(&mut padded);
    assert_eq!(padded.next(16384), None);
    assert_eq!(padded.unit().unwrap().range, 8..12);
    assert!(!padded.verified());
    assert_eq!(task.left(), 6);

    let tail = task.claim(&offered(3), &mut 0).unwrap();
    assert_eq!((tail.offset, tail.length), (12, 2));
    assert_eq!(mapping(&tail), [(5, 0, 2, true)]);
    assert_eq!(tail.next(16384), Some(12..14));
    assert!(!tail.verified());
    let first = task.claim(&offered(0), &mut 0).unwrap();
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
    let old = task.claim(&remote, &mut 0).unwrap();
    assert!(!old.segments[1].selected);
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
    let current = task.claim(&remote, &mut 0).unwrap();
    assert!(current.segments.iter().all(|segment| segment.selected));

    // 旧回执和随后的 Drop 都不能改变新一轮中正被占用的同一片。
    assert!(!old.verified());
    assert!(task.claim(&remote, &mut 0).is_none());
    assert_eq!((task.left(), task.publication_count()), (11, 0));
    assert!(!current.verified());
    assert_eq!((task.left(), task.publication_count()), (7, 1));
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn cancellation_waits_for_the_last_write_before_reissuing_the_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let task = task(&h, &dir).await;
    let remote = offered(1);
    let mut piece = task.claim(&remote, &mut 0).unwrap();
    Arc::get_mut(&mut piece)
        .unwrap()
        .written(0..1, true)
        .unwrap();
    queue_next(&mut piece);
    let writer = piece.clone();
    drop(piece);
    assert!(task.claim(&remote, &mut 0).is_none());
    drop(writer);
    let next = task.claim(&remote, &mut 0).unwrap();
    // 首块写完，第二块仍在途。即便后台写入结束，也不能推断已收到完整响应。
    assert_eq!(next.next(16384), Some(5..6));
    drop(next);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn piece_is_registered_once_until_verified() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let task = task(&h, &dir).await;
    let remote = offered(1);
    let pieces = &task.shared.pieces;
    assert!(pieces.lock().unwrap().is_empty());

    // 第一次连接尚未收到数据就中断，也要保留已注册的片。
    let first = task.claim(&remote, &mut 0).unwrap();
    let registered = Arc::downgrade(&pieces.lock().unwrap()[&1]);
    drop(first);
    let mut second = task.claim(&remote, &mut 0).unwrap();
    assert!(Arc::ptr_eq(
        &registered.upgrade().unwrap(),
        OwnedMutexGuard::mutex(second.piece.as_ref().unwrap())
    ));
    Arc::get_mut(&mut second)
        .unwrap()
        .written(0..1, false)
        .unwrap();
    drop(second);

    let mut third = task.claim(&remote, &mut 0).unwrap();
    assert!(Arc::ptr_eq(
        &registered.upgrade().unwrap(),
        OwnedMutexGuard::mutex(third.piece.as_ref().unwrap())
    ));
    assert_eq!(third.next(16384), Some(5..6));
    Arc::get_mut(&mut third).unwrap().reset();
    drop(third);
    // 校验失败作废块进度，但原片仍能被下一位 Peer 从头领取。
    let retry = task.claim(&remote, &mut 0).unwrap();
    assert_eq!(retry.next(16384), Some(4..5));
    assert!(registered.upgrade().is_some());
    assert!(!retry.verified());
    assert!(pieces.lock().unwrap().is_empty());
    assert!(registered.upgrade().is_none());
    assert!(task.claim(&remote, &mut 0).is_none());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

fn queue_next(piece: &mut Arc<Reservation>) {
    let range = piece.next(16384).unwrap();
    let block = Block::from_range(&piece.shared.meta, piece.index, &range);
    Arc::get_mut(piece)
        .unwrap()
        .pending
        .push((block, Instant::now(), None));
}

#[test]
fn out_of_order_intervals_and_pending_never_overlap() {
    let mut p = Piece::new(0, 0);
    p.segments.push(PieceSegment {
        file_index: 0,
        piece_offset: 0,
        length: 64,
        selected: true,
    });
    p.reset();
    p.begin();
    for begin in [0, 16, 32] {
        assert_eq!(p.next_range(16, false), Some(begin..begin + 16));
        p.pending.push((
            Block {
                index: 0,
                begin,
                length: 16,
            },
            Instant::now(),
            None,
        ));
    }
    p.pending.remove(1);
    p.written(16..32, true).unwrap();
    assert_eq!(p.missing, [0..16, 32..64]);
    assert!(p.written(16..32, true).is_err());
    assert_eq!(p.next_range(16, false), Some(48..64));
    p.pending.clear();
    p.begin();
    assert_eq!(p.next_range(16, false), Some(0..16));
    p.written(0..16, false).unwrap();
    p.written(32..64, false).unwrap();
    assert!(p.has_plain());
    assert!(p.missing.is_empty());
    assert!(p.retry_inherited());
    assert!(!p.has_plain());
    assert_eq!(p.next_range(16, false), Some(16..32));
    assert!(!p.retry_inherited());
}

#[tokio::test(start_paused = true)]
async fn only_written_data_extends_the_piece_deadline() {
    let mut piece = Piece::new(0, 0);
    piece.missing.push(0..32);
    let idle = Duration::from_secs(180);
    assert_eq!(piece.stall_deadline(idle), None);
    tokio::time::advance(Duration::from_secs(5)).await;
    let first = Instant::now();
    let block = Block {
        index: 0,
        begin: 0,
        length: 16,
    };
    piece.record_request(block, None);
    tokio::time::advance(Duration::from_secs(20)).await;
    piece.record_request(Block { begin: 16, ..block }, None);
    assert_eq!(
        piece.stall_deadline(idle),
        Some(first + Duration::from_secs(30))
    );
    piece.remove_request(1);
    piece.written(16..32, false).unwrap();
    assert_eq!(
        piece.stall_deadline(idle),
        Some(first + Duration::from_secs(50))
    );
    assert_eq!(
        piece.stall_deadline(Duration::from_secs(5)),
        Some(first + Duration::from_secs(25))
    );
    piece.remove_request(0);
    assert_eq!(piece.stall_deadline(idle), None);
}
