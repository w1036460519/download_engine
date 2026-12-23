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

fn mapping(piece: &Piece) -> Vec<(usize, u32, u64, u32, bool)> {
    piece
        .segments
        .iter()
        .map(|s| {
            (
                s.file_index,
                s.piece_offset,
                s.file_offset,
                s.length,
                s.selected,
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
    let metrics = h.management().task_metrics(task.id()).await.unwrap();
    assert_eq!(
        (metrics.total_size, metrics.selected_size),
        (Some(11), Some(10))
    );
    let mut cross = task.claim(&offered(1)).unwrap();
    assert_eq!((cross.index, cross.offset, cross.length), (1, 4, 4));
    assert!(cross.is_cross_file());
    assert_eq!(
        mapping(&cross),
        [(0, 0, 4, 1, true), (2, 1, 0, 1, false), (3, 2, 0, 2, true)]
    );
    assert_eq!(cross.next(), Some(4..5));
    assert_eq!(cross.next(), Some(4..5)); // 请求尚未发出，重试规划不能跳块。
    cross.advance(1);
    assert_eq!(cross.next(), Some(5..6));
    cross.advance(1);
    assert_eq!(cross.next(), Some(6..8));
    let changes = task.changes();
    drop(cross);
    assert!(changes.has_changed().unwrap());
    let mut retry = task.claim(&offered(1)).unwrap();
    assert_eq!(retry.next_offset, 0);
    retry.advance(4);
    assert!(!retry.verified());
    assert!(task.claim(&offered(1)).is_none());
    assert_eq!((task.left(), task.publication_count()), (7, 0));

    // 虚拟填充参与摘要，但不向对端请求，也不计入真实文件数或 Tracker 的 left。
    let mut padded = task.claim(&offered(2)).unwrap();
    assert!(!padded.is_cross_file());
    assert_eq!(mapping(&padded), [(3, 0, 2, 1, true)]);
    assert_eq!(padded.next(), Some(8..9));
    padded.advance(1);
    assert_eq!(padded.next(), None);
    assert_eq!(padded.unit().unwrap().range, 8..12);
    assert!(!padded.verified());
    assert_eq!(task.left(), 6);

    let mut tail = task.claim(&offered(3)).unwrap();
    assert_eq!((tail.offset, tail.length), (12, 2));
    assert_eq!(mapping(&tail), [(5, 0, 0, 2, true)]);
    assert_eq!(tail.next(), Some(12..14));
    tail.advance(2);
    assert!(!tail.verified());
    let mut first = task.claim(&offered(0)).unwrap();
    assert_eq!(mapping(&first), [(0, 0, 0, 4, true)]);
    first.advance(4);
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
    let mut old = task.claim(&remote).unwrap();
    assert!(!old.segments[1].selected);
    old.advance(4);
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
    let mut current = task.claim(&remote).unwrap();
    assert!(current.segments.iter().all(|segment| segment.selected));

    // 旧回执和随后的 Drop 都不能改变新一轮中正被占用的同一片。
    assert!(!old.verified());
    assert!(task.claim(&remote).is_none());
    assert_eq!((task.left(), task.publication_count()), (11, 0));
    current.advance(4);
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
    let mut piece = task.claim(&remote).unwrap();
    let first = piece.advance(1);
    piece.written(first, true);
    piece.advance(1);
    let writer = piece.reservation.clone();
    drop(piece);
    assert!(task.claim(&remote).is_none());
    drop(writer);
    let mut next = task.claim(&remote).unwrap();
    // 首块写完，第二块仍在途。即便后台写入结束，也不能推断已收到完整响应。
    assert_eq!(next.next(), Some(5..6));
    drop(next);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
