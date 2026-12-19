//! 路由、缓存和限频的边界通过虚拟时钟验证，无需连接外部网络。
use super::{
    routing::K,
    store::{Inbound, Store},
    *,
};
use std::{net::Ipv4Addr, time::Duration};
use tokio::time::advance;

fn endpoint(prefix: u8, host: u8) -> Addr {
    Addr::new(Ipv4Addr::new(192, 0, prefix, host), 6001)
}
fn contact(id: u8, prefix: u8) -> Contact {
    Contact {
        id: [id; 20],
        addr: endpoint(prefix, id),
    }
}

#[tokio::test(start_paused = true)]
async fn split_near_local_and_refresh_only_stale_buckets() {
    let mut table = Table::new([0; 20]);
    for id in 128..=136 {
        table.success(contact(id, id));
    }
    assert_eq!(table.len(), K);
    let near = contact(1, 1);
    table.success(near);
    assert_eq!(table.len(), K + 1);
    assert_eq!(table.nearest([0; 20], None, true)[0], near);
    assert_eq!(table.nearest([0; 20], Some(near.addr), true).len(), K);
    assert!(table.refresh([0; 20]).is_none());
    advance(Duration::from_secs(900)).await;
    assert!(table.nearest([0; 20], None, true).is_empty());
    assert!(table.snapshot().is_empty());
    let (target, probe) = table.refresh([0; 20]).unwrap();
    assert_ne!(target[0] & 128, 0);
    assert!(probe.is_some());
    let (target, probe) = table.refresh([255; 20]).unwrap();
    assert_eq!(target[0] & 128, 0);
    assert_eq!(probe, Some(near));
    assert!(table.refresh([0; 20]).is_none());
}

#[test]
fn only_verified_unique_addresses_refresh_and_only_consecutive_timeouts_evict() {
    let mut table = Table::new([0; 20]);
    let n = contact(1, 1);
    table.heard(n);
    table.success(contact(0, 2));
    assert_eq!(table.len(), 0);
    table.success(n);
    table.success(contact(1, 2));
    table.success(Contact { id: [3; 20], ..n });
    table.success(contact(2, 1));
    table.success(contact(3, 1));
    assert_eq!(table.len(), 2);
    table.timeout(n);
    table.success(n);
    table.timeout(n);
    table.timeout(contact(1, 2));
    assert!(table.snapshot().contains(&n.addr));
    table.timeout(n);
    assert_eq!(table.snapshot(), vec![contact(2, 1).addr]);
}

#[tokio::test(start_paused = true)]
async fn tokens_expire_and_are_scoped_to_ip_target_and_local_node() {
    let tokens = Tokens::new().unwrap();
    let ip = *endpoint(1, 1).ip();
    let hash = [1; 20];
    let key = tokens.issue(ip, hash);
    assert!(tokens.valid(ip, hash, &key));
    assert!(!tokens.valid(*endpoint(1, 2).ip(), hash, &key));
    assert!(!tokens.valid(ip, [2; 20], &key));
    assert!(!Tokens::new().unwrap().valid(ip, hash, &key));
    advance(Duration::from_secs(599)).await;
    assert!(tokens.valid(ip, hash, &key));
    advance(Duration::from_secs(1)).await;
    assert!(!tokens.valid(ip, hash, &key));
}

#[tokio::test(start_paused = true)]
async fn peer_store_bounds_prefix_swarm_and_total_and_reclaims_expired_entries() {
    let mut store = Store::default();
    let target = [0; 20];
    for prefix in 0..8 {
        for host in 1..=8 {
            assert!(store.insert(target, endpoint(prefix, host)));
        }
        assert!(!store.insert(target, endpoint(prefix, 9)));
    }
    assert!(!store.insert(target, endpoint(9, 1)));
    assert_eq!(store.get(target).unwrap().len(), 32);
    for id in 1..=255 {
        assert!(store.insert([id; 20], endpoint(1, 1)));
    }
    let mut new_target = target;
    new_target[0] = 1;
    assert!(!store.insert(new_target, endpoint(1, 1)));
    advance(Duration::from_secs(1799)).await;
    assert!(store.insert(target, endpoint(1, 1)));
    advance(Duration::from_secs(1)).await;
    assert_eq!(store.get(target).unwrap(), vec![endpoint(1, 1)]);
    assert!(store.insert(new_target, endpoint(2, 1)));
}

#[tokio::test(start_paused = true)]
async fn inbound_limit_is_shared_within_prefix_and_recovers_after_window() {
    let mut limits = Inbound::default();
    for host in 1..=16 {
        assert!(limits.admit(endpoint(1, host)));
    }
    assert!(!limits.admit(endpoint(1, 17)));
    assert!(limits.admit(endpoint(2, 1)));
    advance(Duration::from_secs(1)).await;
    assert!(limits.admit(endpoint(1, 17)));
}

#[test]
fn invalid_ports_and_non_unicast_ipv4_are_ineligible_even_with_permissive_policy() {
    for ip in ["0.1.2.3", "169.254.1.2", "224.1.2.3", "255.255.255.255"] {
        assert!(!valid(Addr::new(ip.parse().unwrap(), 6800)));
    }
    assert!(!valid(Addr::new(Ipv4Addr::LOCALHOST, 0)));
}
