//! 单个磁链解析阶段共享一份元数据。锁内只处理内存状态，绝不等待网络。
use crate::bt::{
    BLOCK, Handoff, InfoHash,
    bencode::MAX_BYTES,
    resume::{PeerPool, wall_ms},
};
use std::{
    collections::HashSet,
    net::SocketAddr as Key,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    time::Instant,
};

enum Block {
    Pending,
    Claimed,
    Done(Box<[u8]>),
}
enum State {
    Pending,
    Failed,
    Complete(Option<Vec<u8>>),
}
struct MetadataPiece {
    min: Option<(usize, Key)>,
    max: Option<(usize, Key)>,
    peers: HashSet<Key>,
    // 下标就是 BEP 9 piece 编号。
    blocks: Vec<Block>,
    state: State,
}
impl Default for MetadataPiece {
    fn default() -> Self {
        Self {
            min: None,
            max: None,
            peers: Default::default(),
            blocks: vec![Block::Pending],
            state: State::Pending,
        }
    }
}
impl MetadataPiece {
    fn observe(&mut self, key: Key, size: usize) -> bool {
        if !(1..=MAX_BYTES).contains(&size) {
            return false;
        }
        let mut changed = false;
        if self.min.is_none_or(|(n, _)| size < n) {
            self.min = Some((size, key));
            changed = true;
        }
        if self.max.is_none_or(|(n, _)| size > n) {
            self.max = Some((size, key));
            self.blocks
                .resize_with(size.div_ceil(BLOCK), || Block::Pending);
            changed = true;
        }
        changed
    }
    fn verify(&mut self, id: InfoHash) {
        let Some((size, _)) = self.min else { return };
        let prefix = &self.blocks[..size.div_ceil(BLOCK)];
        if !prefix.iter().all(|b| matches!(b, Block::Done(_))) {
            return;
        }
        let mut raw = Vec::with_capacity(size);
        for block in prefix {
            let Block::Done(bytes) = block else {
                unreachable!()
            };
            let n = (size - raw.len()).min(BLOCK);
            if bytes.len() < n {
                self.state = State::Failed;
                return;
            }
            raw.extend_from_slice(&bytes[..n]);
        }
        self.state = if id.verify(&raw) {
            self.blocks.clear();
            State::Complete(Some(raw))
        } else {
            State::Failed
        };
    }
}
#[derive(Default)]
struct Round {
    epoch: u64,
    piece: MetadataPiece,
    ready: Option<usize>,
    handoffs: Vec<Box<Handoff>>,
}
pub(crate) struct MetadataPool {
    inner: Mutex<Round>,
    peers: Arc<Mutex<PeerPool>>,
    pub failed: Notify,
    pub(super) changed: watch::Sender<()>,
}
pub(super) enum Action<'a> {
    Fetch(Lease<'a>),
    Wait(Option<Instant>),
    Finish(Vec<u8>, Winner<'a>),
    Handoff(usize),
}
pub(super) struct Lease<'a> {
    pool: &'a MetadataPool,
    epoch: u64,
    key: Key,
    pub index: usize,
}
pub(super) struct Winner<'a> {
    pool: &'a MetadataPool,
    pub published: bool,
}
impl MetadataPool {
    pub fn new(peers: Arc<Mutex<PeerPool>>) -> Self {
        Self {
            inner: Default::default(),
            peers,
            failed: Default::default(),
            changed: watch::channel(()).0,
        }
    }
    fn check(&self, p: &mut MetadataPiece, id: InfoHash) {
        p.verify(id);
        if matches!(p.state, State::Failed) {
            self.failed.notify_one()
        }
        self.changed.send_replace(());
    }
    pub(super) fn next(&self, key: Key, size: Option<usize>, id: InfoHash) -> Action<'_> {
        let mut r = self.inner.lock().unwrap();
        if let Some(n) = r.ready {
            return Action::Handoff(n);
        }
        let until = self
            .peers
            .lock()
            .unwrap()
            .retry
            .get(&key)
            .and_then(|p| p.until);
        if until.is_some_and(|t| t > Instant::now()) {
            return Action::Wait(until);
        }
        let epoch = r.epoch;
        let p = &mut r.piece;
        if matches!(p.state, State::Pending) && size.is_some_and(|n| p.observe(key, n)) {
            self.check(p, id)
        }
        match &mut p.state {
            State::Complete(raw) => {
                return raw.take().map_or(Action::Wait(None), |v| {
                    Action::Finish(
                        v,
                        Winner {
                            pool: self,
                            published: false,
                        },
                    )
                });
            }
            State::Failed => return Action::Wait(None),
            State::Pending => {}
        }
        let count = size.map_or(p.blocks.len(), |n| n.div_ceil(BLOCK));
        let Some(index) = p
            .blocks
            .iter()
            .take(count)
            .position(|b| matches!(b, Block::Pending))
        else {
            return Action::Wait(None);
        };
        p.blocks[index] = Block::Claimed;
        p.peers.insert(key);
        Action::Fetch(Lease {
            pool: self,
            key,
            index,
            epoch,
        })
    }
    pub fn reset_failed(&self) {
        let mut r = self.inner.lock().unwrap();
        let p = &r.piece;
        if !matches!(p.state, State::Failed) {
            return;
        }
        let (lo, source) = p.min.unwrap();
        let hi = p.max.unwrap().0;
        let mut peers = self.peers.lock().unwrap();
        let now = Instant::now();
        let mut delay = |key: &Key, base: u64, span: u64| {
            if let Some(retry) = peers.retry.get_mut(key) {
                let secs = base + u64::from(getrandom::u32().unwrap_or_default()) % span;
                let until = (now + Duration::from_secs(secs)).max(retry.until.unwrap_or(now));
                retry.until = Some(until);
                retry.direct_backoff = false;
                retry.timing.next_at_ms = Some(wall_ms() + (until - now).as_millis() as u64);
            }
        };
        if lo == hi {
            for key in &p.peers {
                delay(key, 5, 26)
            }
        } else {
            delay(&source, 60, 31)
        }
        drop(peers);
        r.epoch += 1;
        r.piece = Default::default();
        self.changed.send_replace(());
    }
    pub fn ready(&self, count: usize) {
        self.inner.lock().unwrap().ready = Some(count);
        self.changed.send_replace(());
    }
    pub(super) fn retain(&self, h: Box<Handoff>) {
        self.inner.lock().unwrap().handoffs.push(h)
    }
    pub fn drain(&self) -> Vec<Box<Handoff>> {
        std::mem::take(&mut self.inner.lock().unwrap().handoffs)
    }
}
impl Lease<'_> {
    // 请求尚在途时收到补充握手，也要立即允许其他 Peer 领取新块。
    pub fn observe(&self, size: usize, id: InfoHash) {
        let mut r = self.pool.inner.lock().unwrap();
        if self.epoch == r.epoch
            && matches!(r.piece.state, State::Pending)
            && r.piece.observe(self.key, size)
        {
            self.pool.check(&mut r.piece, id);
        }
    }
    pub fn commit(self, total: usize, data: &[u8], id: InfoHash) -> bool {
        let mut r = self.pool.inner.lock().unwrap();
        if r.epoch != self.epoch || !matches!(r.piece.state, State::Pending) {
            return false;
        }
        let p = &mut r.piece;
        p.observe(self.key, total);
        p.blocks[self.index] = Block::Done(data.into());
        self.pool.check(p, id);
        true
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut r = self.pool.inner.lock().unwrap();
        if r.epoch == self.epoch && matches!(r.piece.blocks.get(self.index), Some(Block::Claimed)) {
            r.piece.blocks[self.index] = Block::Pending;
            self.pool.changed.send_replace(());
        }
    }
}
// 片层补取或解析中止时，不能让其他连接永远等待已退出的提交者。
impl Drop for Winner<'_> {
    fn drop(&mut self) {
        if !self.published {
            let mut r = self.pool.inner.lock().unwrap();
            r.epoch += 1;
            r.piece = Default::default();
            self.pool.changed.send_replace(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};
    fn key(n: u16) -> Key {
        ([127, 0, 0, 1], n).into()
    }
    fn pool() -> MetadataPool {
        let mut p = PeerPool::default();
        for n in 1..=4 {
            p.retry.insert(key(n), Default::default());
        }
        MetadataPool::new(Arc::new(Mutex::new(p)))
    }
    fn hash(raw: &[u8]) -> InfoHash {
        InfoHash::Sha1(Sha1::digest(raw).into())
    }
    fn take(p: &MetadataPool, n: u16, size: Option<usize>, id: InfoHash) -> Lease<'_> {
        let Action::Fetch(l) = p.next(key(n), size, id) else {
            panic!("expected claim")
        };
        l
    }
    #[test]
    fn unknown_size_return_expand_and_truncate() {
        let p = pool();
        let raw = vec![7; BLOCK + 3];
        let id = hash(&raw);
        let a = take(&p, 1, None, id);
        assert_eq!(a.index, 0);
        assert!(matches!(p.next(key(2), None, id), Action::Wait(None)));
        drop(a);
        take(&p, 2, None, id).commit(raw.len(), &raw[..BLOCK], id);
        let b = take(&p, 1, Some(BLOCK * 2), id);
        assert_eq!(b.index, 1);
        b.commit(2 * BLOCK, &vec![7; BLOCK], id);
        let Action::Finish(v, _winner) = p.next(key(1), None, id) else {
            panic!()
        };
        assert_eq!(v, raw);
        assert!(matches!(p.next(key(2), None, id), Action::Wait(None)));
    }
    #[test]
    fn conflict_only_delays_first_min_and_discards_old_response() {
        let p = pool();
        let id = hash(b"ok");
        let a = take(&p, 1, Some(2), id);
        let b = take(&p, 2, Some(BLOCK + 1), id);
        assert!(matches!(p.next(key(3), Some(2), id), Action::Wait(None)));
        let now = Instant::now();
        a.commit(2, b"no", id);
        p.reset_failed();
        let Action::Wait(Some(t)) = p.next(key(1), Some(2), id) else {
            panic!()
        };
        assert!(
            t >= now + Duration::from_secs(60) && t <= Instant::now() + Duration::from_secs(90)
        );
        let _c = take(&p, 3, Some(2), id);
        let _d = take(&p, 2, Some(BLOCK + 1), id);
        b.commit(BLOCK + 1, b"x", id);
        assert!(matches!(
            p.inner.lock().unwrap().piece.blocks[1],
            Block::Claimed
        ));
    }
    #[test]
    fn new_handshake_expands_before_first_response() {
        let p = pool();
        let id = hash(b"ok");
        let a = take(&p, 1, None, id);
        a.observe(BLOCK + 1, id);
        let b = take(&p, 2, None, id);
        assert_eq!(b.index, 1);
    }
    #[test]
    fn equal_sizes_delay_claimants_only() {
        let p = pool();
        let id = hash(b"ok");
        drop(take(&p, 1, Some(2), id));
        let now = Instant::now();
        take(&p, 2, Some(2), id).commit(2, b"no", id);
        p.reset_failed();
        for n in 1..=2 {
            let Action::Wait(Some(t)) = p.next(key(n), None, id) else {
                panic!()
            };
            assert!(
                t >= now + Duration::from_secs(5) && t <= Instant::now() + Duration::from_secs(30)
            );
        }
        assert_eq!(take(&p, 3, None, id).index, 0);
    }
}
