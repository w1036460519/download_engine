//! BEP 29 逐包测试。虚拟时钟分离网络往返、丢包退避与本机等待时间。
use super::{
    congestion::Control,
    flow::{CAPACITY, MAX_FLIGHT, Receive, SendWindow},
    wire::{Kind, MAX_PACKET, MSS, Packet},
};
use bytes::Bytes;
use std::{collections::VecDeque, time::Duration};
use tokio::time::{Instant, advance};

fn state(ack: u16) -> Packet {
    Packet {
        kind: Kind::State,
        id: u16::MAX,
        stamp: 42,
        delay: 0,
        seq: 5,
        ack,
        window: 65536,
        sack: 0,
        body: Bytes::new(),
    }
}
fn segment(seq: u16, body: &'static [u8]) -> Packet {
    Packet {
        seq,
        kind: Kind::Data,
        body: Bytes::from_static(body),
        ..state(0)
    }
}

#[test]
fn short_sack_is_read_but_only_four_or_eight_bytes_are_emitted() {
    let mut raw = state(7).encode();
    raw[1] = 2;
    raw.extend([1, 2, 0x11, 0x22, 0, 1, 0x81]);
    let mut p = Packet::parse(&raw).unwrap();
    assert_eq!(p.sack, 0x81);
    assert_eq!(&p.encode()[20..], &[0, 4, 0x81, 0, 0, 0]);
    p.sack |= 1u64 << 63;
    assert_eq!(&p.encode()[20..], &[0, 8, 0x81, 0, 0, 0, 0, 0, 0, 0x80]);
    assert_eq!(Packet::parse(&p.encode()).unwrap().sack, p.sack);
}

#[test]
fn invalid_extension_chains_and_truncated_headers_are_rejected() {
    let mut p = state(7);
    p.sack = 1;
    let mut raw = p.encode();
    for n in 0..raw.len() {
        assert!(Packet::parse(&raw[..n]).is_none());
    }
    raw[20] = 1;
    raw.extend([0, 1, 1]);
    assert!(Packet::parse(&raw).is_none());
    let mut raw = state(1).encode();
    raw[1] = 2;
    for _ in 0..8 {
        raw.extend([2, 0]);
    }
    raw.extend([0, 0]);
    assert!(Packet::parse(&raw).is_none());
    let mut raw = state(1).encode();
    for kind in [0x01, 0x02, 0x51, 0xff] {
        raw[0] = kind;
        assert!(Packet::parse(&raw).is_none());
    }
    raw[0] = 1;
    raw.resize(MAX_PACKET + 1, 1);
    assert!(Packet::parse(&raw).is_none());
}

#[test]
fn fin_and_duplicate_data_cross_sequence_wrap_only_after_the_gap_is_filled() {
    let mut rx = Receive::new(65534);
    let mut ready = VecDeque::new();
    let fin = Packet {
        kind: Kind::Fin,
        ..segment(1, b"!")
    };
    for p in [
        fin.clone(),
        segment(0, b"B"),
        segment(0, b"bad"),
        segment(2, b"after"),
        segment(65534, b"old"),
    ] {
        rx.insert(p, &mut ready).unwrap();
    }
    assert_eq!((rx.ack, rx.sack(), rx.eof), (65534, 3, false));
    assert!(ready.is_empty());
    assert_eq!(rx.free(0), CAPACITY - 2);
    rx.insert(segment(65535, b"A"), &mut ready).unwrap();
    rx.insert(fin, &mut ready).unwrap();
    assert_eq!(ready.make_contiguous(), b"AB!");
    assert_eq!((rx.ack, rx.sack(), rx.eof), (1, 0, true));
}

#[test]
fn out_of_order_data_cannot_take_the_space_reserved_for_the_missing_packet() {
    let mut rx = Receive::new(3);
    let mut ready = VecDeque::from(vec![0; CAPACITY - MAX_PACKET]);
    rx.insert(segment(5, b"later"), &mut ready).unwrap();
    assert_eq!(rx.sack(), 0);
    rx.insert(segment(4, b"first"), &mut ready).unwrap();
    assert_eq!(rx.ack, 4);
    ready.clear();
    rx.insert(segment(5, b"later"), &mut ready).unwrap();
    assert_eq!(ready.make_contiguous(), b"later");
    assert_eq!(rx.free(ready.len()), CAPACITY - 5);
}

#[tokio::test(start_paused = true)]
async fn fast_retransmit_keeps_original_bytes_and_ignores_future_acknowledgments() {
    let mut tx = SendWindow::new(65535, 65536);
    for body in *b"abcd" {
        tx.sent(Kind::Data, Bytes::from(vec![body; 10]));
    }
    tx.acknowledge(&Packet {
        window: 0,
        ..state(3)
    });
    assert_eq!(tx.credit(), MSS * 2 - 40);
    let ack = Packet {
        sack: 7,
        ..state(65534)
    };
    tx.acknowledge(&ack);
    assert_eq!(tx.credit(), MSS * 2 - 10);
    assert_eq!(tx.deadline(), Some(Instant::now()));
    let (seq, kind, bytes) = tx.retry().unwrap().unwrap();
    assert_eq!(
        (seq, kind, bytes),
        (65535, Kind::Data, Bytes::from(vec![b'a'; 10]))
    );
    assert_eq!(tx.control.limit, MSS);
    tx.resent(seq);
    tx.acknowledge(&ack);
    assert!(tx.retry().unwrap().is_none());
    // 较早的 ACK 不可把已选择确认的数据变成一个永远等不到的缺口。
    tx.acknowledge(&state(65535));
    assert!(tx.deadline().is_some());
    tx.acknowledge(&state(2));
    assert!(tx.is_empty());
    tx.sent(Kind::Fin, Bytes::new());
    assert!(!tx.finished);
    tx.acknowledge(&state(3));
    assert!(tx.finished);
}

#[tokio::test(start_paused = true)]
async fn duplicate_ack_loss_and_timeout_backoff_do_not_sample_retransmitted_rtt() {
    let mut tx = SendWindow::new(2, 65536);
    tx.sent(Kind::Data, Bytes::from_static(b"original"));
    for _ in 0..2 {
        tx.acknowledge(&state(1));
    }
    assert!(tx.retry().unwrap().is_none());
    tx.acknowledge(&state(1));
    assert_eq!(tx.retry().unwrap().unwrap().0, 2);
    advance(Duration::from_secs(2)).await;
    tx.resent(2);
    assert!(tx.retry().unwrap().is_none());
    advance(Duration::from_secs(1)).await;
    assert_eq!(tx.retry().unwrap().unwrap().0, 2);
    tx.resent(2);
    assert_eq!(tx.deadline(), Some(Instant::now() + Duration::from_secs(2)));
    tx.acknowledge(&state(2));
    assert_eq!(tx.control.rto, Duration::from_secs(2));
    assert_eq!(tx.credit(), 150);
    tx.acknowledge(&Packet {
        window: 0,
        ..state(2)
    });
    assert_eq!(tx.credit(), 0);
    tx.acknowledge(&state(2));
    for _ in 0..MAX_FLIGHT {
        tx.sent(Kind::Data, Bytes::from_static(b"a"));
    }
    assert_eq!(tx.credit(), 0);
}

#[tokio::test(start_paused = true)]
async fn delay_base_wraps_and_expires_without_growing_an_idle_flow() {
    let mut c = Control::default();
    c.acknowledged(u32::MAX - 10, 2 * MSS, true);
    assert_eq!(c.limit, 3 * MSS);
    c.acknowledged(9, 3 * MSS, false);
    assert_eq!(c.limit, 3 * MSS);
    for _ in 0..3 {
        c.acknowledged(250_000, 3 * MSS, false);
    }
    assert_eq!(c.limit, 2 * MSS);
    advance(Duration::from_secs(121)).await;
    c.acknowledged(250_000, 2 * MSS, true);
    assert_eq!(c.limit, 3 * MSS);
    c.sample(Duration::from_millis(10));
    assert_eq!(c.rto, Duration::from_millis(500));
}

#[test]
fn early_fin_cannot_truncate_already_buffered_data_across_wrap() {
    let mut rx = Receive::new(65534);
    let mut ready = VecDeque::new();
    rx.insert(segment(0, b"b"), &mut ready).unwrap();
    let fin = Packet {
        kind: Kind::Fin,
        ..segment(65535, b"")
    };
    assert_eq!(
        rx.insert(fin, &mut ready).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert!(!rx.eof && ready.is_empty());
    rx.insert(segment(65535, b"a"), &mut ready).unwrap();
    assert_eq!(ready.make_contiguous(), b"ab");
    assert_eq!(rx.ack, 0);
}

#[tokio::test(start_paused = true)]
async fn retransmit_budget_applies_to_fin_even_without_a_data_payload() {
    let mut tx = SendWindow::new(65535, 65536);
    tx.sent(Kind::Fin, Bytes::new());
    for _ in 0..6 {
        let delay = tx.deadline().unwrap() - Instant::now();
        assert!(delay > Duration::ZERO && delay <= Duration::from_secs(60));
        advance(delay).await;
        assert_eq!(
            tx.retry().unwrap().unwrap(),
            (65535, Kind::Fin, Bytes::new())
        );
        tx.resent(65535);
    }
    advance(tx.deadline().unwrap() - Instant::now()).await;
    assert_eq!(tx.retry().unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    assert!(!tx.finished);
}

#[tokio::test(start_paused = true)]
async fn one_congestion_reduction_per_round_trip_and_immediate_timeout_backoff() {
    let mut c = Control::default();
    c.sample(Duration::from_millis(100));
    c.loss(false);
    let once = c.limit;
    advance(Duration::from_millis(99)).await;
    c.loss(false);
    assert_eq!(c.limit, once);
    advance(Duration::from_millis(1)).await;
    c.loss(false);
    assert_eq!(c.limit, once / 2);
    c.loss(true);
    assert_eq!(c.limit, 150);
}

#[tokio::test(start_paused = true)]
async fn delay_samples_across_buckets_keep_the_lowest_base_until_it_expires() {
    let mut c = Control::default();
    c.acknowledged(100, 2 * MSS, true);
    advance(Duration::from_secs(11)).await;
    for _ in 0..3 {
        c.acknowledged(300_000, 3 * MSS, false);
    }
    assert_eq!(c.limit, 2 * MSS);
    advance(Duration::from_secs(111)).await;
    c.acknowledged(300_000, 2 * MSS, true);
    assert_eq!(c.limit, 3 * MSS);
}
