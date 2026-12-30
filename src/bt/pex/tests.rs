//! 地址族、候选容量和线格式边界。地址只用于内存计算。
use super::{
    reachable,
    wire::{BATCH, diff, parse},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
};

#[test]
fn public_peers_cannot_disclose_or_introduce_local_and_reserved_addresses() {
    let remote = "203.0.113.1:8000".parse().unwrap();
    for addr in [
        "127.0.0.1:1",
        "192.168.1.1:1",
        "10.0.0.1:1",
        "0.1.2.3:1",
        "169.254.1.1:1",
        "100.64.1.1:1",
        "224.0.0.1:1",
        "[::1]:1",
        "[fc00::1]:1",
        "[fe80::1]:2",
        "[::ffff:127.0.0.1]:8",
        "[ff02::1]:1",
        "[::]:2",
        "203.0.113.2:0",
    ] {
        assert!(!reachable(remote, addr.parse().unwrap()), "{addr}");
    }
    assert!(reachable(remote, "[2001:db8::1]:6000".parse().unwrap()));
    assert!(reachable(remote, "192.0.2.10:6000".parse().unwrap()));
}

#[test]
fn ipv4_and_ipv6_share_one_limit_and_sent_snapshots_retain_unsent_changes() {
    let mut live = BTreeMap::new();
    let mut sent = BTreeSet::new();
    for i in 1..=53 {
        live.insert(SocketAddr::from(([192, 0, 2, i], 6100)), 16);
        sent.insert(SocketAddr::from(([198, 51, 100, i], 6200)));
    }
    let v6: SocketAddr = "[2001:db8::1]:6000".parse().unwrap();
    live.insert(v6, 1);
    let first = diff(9, &sent, &live).unwrap();
    let one = parse(&first.packet[6..], false).unwrap();
    assert_eq!((one.added.len(), one.dropped.len()), (BATCH, BATCH));
    let second = diff(9, &first.next, &live).unwrap();
    let two = parse(&second.packet[6..], false).unwrap();
    assert_eq!((two.added.len(), two.dropped.len()), (4, 3));
    assert!(two.added.contains(&v6));
    assert_eq!(second.next, live.keys().copied().collect());
    assert!(diff(9, &second.next, &live).is_none());
}

#[test]
fn invalid_deltas_are_rejected_atomically() {
    for body in [
        b"de".as_slice(),
        b"d7:added.f0:e",
        b"d5:added6:abcdefeX",
        b"d5:added12:abcdefabcdefe",
        b"d5:added6:abcdef7:dropped6:abcdefe",
        b"d5:added6:abcdef5:added0:e",
        b"d6:added66:abcdefe",
        b"d5:added6:abcdef7:added.f0:e",
        b"d5:addedi1ee",
        b"d8:dropped617:12345678901234567e",
    ] {
        assert!(parse(body, true).is_err(), "{body:?}");
    }
    let mut raw = b"d5:added306:".to_vec();
    for i in 1..=51 {
        raw.extend([192, 0, 2, i, 1, 2]);
    }
    raw.push(b'e');
    assert_eq!(parse(&raw, true).unwrap().added.len(), 51);
    assert!(parse(&raw, false).is_err());
    assert!(parse(&[0; 8193], true).is_err());
}

#[test]
fn task_pex_ignores_dropped_and_keeps_independent_valid_addresses() {
    use super::wire::additions;
    let delta = additions(
        b"d5:added12:abcdefabcdef7:added.f0:6:added61:x7:dropped6:abcdefe",
        true,
    )
    .unwrap();
    assert_eq!(delta.added.len(), 1);
    assert!(delta.dropped.is_empty());
    assert!(
        additions(b"d7:dropped6:abcdefe", false)
            .unwrap()
            .added
            .is_empty()
    );
    assert!(additions(b"d5:added6:abcdefeX", true).is_err());
    let mut many = b"d5:added306:".to_vec();
    many.extend(b"abcdef".repeat(51));
    many.push(b'e');
    assert!(additions(&many, false).is_err());
}
