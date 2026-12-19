//! 只保存经令牌验证的公开对端。令牌绑定请求 IP、目标和时间窗，不跨节点或网络版本复用。
use super::{Addr, Failure, Id, Result, subnet};
use crate::network::Expiry;
use aws_lc_rs::hmac;
use std::{collections::HashMap, net::Ipv4Addr, time::Duration};
use tokio::time::Instant;

const WINDOW: u64 = 300;
const LIFETIME: Duration = Duration::from_secs(30 * 60);
const MAX_SWARMS: usize = 256;
const MAX_PEERS: usize = 64;
const MAX_PREFIX: usize = 8;

pub(super) struct Tokens {
    key: hmac::Key, // 只保留在当前节点内存
    start: Instant, // 单调时钟，不受系统时间校准影响
}
impl Tokens {
    pub fn new() -> Result<Self> {
        let key = zeroize::Zeroizing::new(super::random::<32>()?);
        Ok(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, key.as_ref()),
            start: Instant::now(),
        })
    }
    fn slot(&self) -> u64 {
        self.start.elapsed().as_secs() / WINDOW
    }
    fn input(ip: Ipv4Addr, target: Id, slot: u64) -> [u8; 32] {
        let mut data = [0; 32];
        data[..4].copy_from_slice(&ip.octets());
        data[4..24].copy_from_slice(&target);
        data[24..].copy_from_slice(&slot.to_be_bytes());
        data
    }
    pub fn issue(&self, ip: Ipv4Addr, target: Id) -> Vec<u8> {
        hmac::sign(&self.key, &Self::input(ip, target, self.slot()))
            .as_ref()
            .to_vec()
    }
    pub fn valid(&self, ip: Ipv4Addr, target: Id, token: &[u8]) -> bool {
        let slot = self.slot();
        (slot.saturating_sub(1)..=slot)
            .any(|s| hmac::verify(&self.key, &Self::input(ip, target, s), token).is_ok())
    }
}

#[derive(Default)]
pub(super) struct Store {
    peers: HashMap<Id, Vec<(Addr, Instant)>>, // 每个地址只保留本次通告的过期时刻
    expiry: Expiry,
}

impl Store {
    fn sweep(&mut self, now: Instant) {
        if !self.expiry.begin_sweep(now) {
            return;
        }
        self.peers.retain(|_, peers| {
            peers.retain(|&(_, until)| self.expiry.retain(until, now));
            !peers.is_empty()
        });
    }

    pub fn insert(&mut self, target: Id, addr: Addr) -> bool {
        let now = Instant::now();
        self.sweep(now);
        if self.peers.len() >= MAX_SWARMS && !self.peers.contains_key(&target) {
            return false;
        }
        let until = now + LIFETIME;
        let list = self.peers.entry(target).or_default();
        if let Some((_, at)) = list.iter_mut().find(|(a, _)| *a == addr) {
            *at = until;
            return true;
        }
        if list.len() >= MAX_PEERS
            || list
                .iter()
                .filter(|(a, _)| subnet(*a) == subnet(addr))
                .count()
                >= MAX_PREFIX
        {
            return false;
        }
        self.expiry.note(until);
        list.push((addr, until));
        true
    }
    pub fn get(&mut self, target: Id) -> Result<Vec<Addr>> {
        self.sweep(Instant::now());
        let Some(list) = self.peers.get_mut(&target) else {
            return Ok(Vec::new());
        };
        // 每轮从不同起点取有界子集，避免长期只返回先到的地址。
        if list.len() > 32 {
            let offset = getrandom::u32().map_err(|_| Failure::Random)? as usize % list.len();
            list.rotate_left(offset);
        }
        Ok(list.iter().take(32).map(|(addr, _)| *addr).collect())
    }
}

pub(super) use crate::network::udp::Inbound;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn one_active_swarm_cannot_keep_cold_peer_vectors_alive() {
        let mut store = Store::default();
        let a = Addr::new(Ipv4Addr::LOCALHOST, 6600);
        let hot = [0; 20];
        for n in 0..128 {
            assert!(store.insert([n; 20], a));
        }
        tokio::time::advance(LIFETIME / 2).await;
        assert!(store.insert(hot, a));
        tokio::time::advance(LIFETIME / 2).await;
        assert_eq!(store.get(hot).unwrap(), vec![a]);
        assert_eq!(store.peers.len(), 1);
        tokio::time::advance(LIFETIME / 2).await;
        assert!(store.get(hot).unwrap().is_empty());
        assert!(store.peers.is_empty());
    }
}
