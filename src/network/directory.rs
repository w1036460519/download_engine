//! 仅合并同协议的可信节点，保留每项任务自己的候选和授权。
use super::*;
#[cfg(test)]
mod tests;
use crate::PeerId;
use std::{
    hash::{BuildHasher, RandomState},
    num::NonZeroU64,
};

/// 当前来源最近的路径结果和累计计数，不保留历史票据。
#[derive(Clone, Copy, Debug, Default)]
pub struct SourceStats {
    pub attempts: u64,                         // 发起的尝试数
    pub successes: u64,                        // 本来源发起并建立的连接数
    pub last_success: Option<Path>,            // 最近成功路径
    pub last_failure: Option<(Path, Failure)>, // 最近失败路径与原因
    pub elapsed: Duration,                     // 最近一次尝试耗时
}

/// 只有内建 BT 出站驱动可以按候选合并计费。公开登记的 scope 不能冒充驱动授权。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Registration {
    Standard,
    BtV1,
    BtV2,
}

/// 凭证按路径分开保存，名额在候选最后一条路径释放时归还。
/// 经验证的跨任务身份、HTTP、入站等普通来源仍按原来的独立登记计费。
#[derive(Default)]
pub(super) struct Directory {
    bindings: HashMap<Source, Binding>,
    quota: Quota,
}

#[derive(Default)]
struct Quota {
    total: usize,
    tasks: HashMap<TaskId, usize>,
    // 仅用于内建 BT 出站。候选编号不跨实例、寻址版本或地址复用。
    paths: HashMap<PeerRef, usize>,
}

impl Quota {
    fn add(&mut self, source: Source, kind: Registration) {
        if kind != Registration::Standard
            && let Some(peer) = source.peer
        {
            let paths = self.paths.entry(peer).or_default();
            *paths += 1;
            if *paths > 1 {
                return;
            }
        }
        self.total += 1;
        *self.tasks.entry(source.task).or_default() += 1;
    }

    fn release(&mut self, source: Source, kind: Registration) {
        if kind != Registration::Standard
            && let Some(peer) = source.peer
            && let Some(paths) = self.paths.get_mut(&peer)
        {
            *paths -= 1;
            if *paths != 0 {
                return;
            }
            self.paths.remove(&peer);
        }
        self.total -= 1;
        if let Some(count) = self.tasks.get_mut(&source.task) {
            *count -= 1;
            if *count == 0 {
                self.tasks.remove(&source.task);
            }
        }
    }
}

impl Directory {
    pub fn occupied(&self) -> usize {
        self.quota.total
    }

    pub fn get(&self, key: &Source) -> Option<&Binding> {
        self.bindings.get(key)
    }

    pub fn get_mut(&mut self, key: &Source) -> Option<&mut Binding> {
        self.bindings.get_mut(key)
    }

    fn insert(&mut self, source: Source, binding: Binding) {
        self.quota.add(source, binding.kind);
        let old = self.bindings.insert(source, binding);
        debug_assert!(old.is_none());
    }

    pub fn remove(&mut self, source: &Source) {
        if let Some(b) = self.bindings.remove(source) {
            self.quota.release(*source, b.kind);
        }
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Source, &Binding) -> bool) {
        self.bindings.retain(|source, b| {
            let retain = keep(source, b);
            if !retain {
                self.quota.release(*source, b.kind);
            }
            retain
        });
    }

    pub fn clear(&mut self) {
        self.bindings.clear();
        self.quota = Quota::default();
    }
}

pub(super) struct Binding {
    kind: Registration,
    pub temporary: bool, // 直收入站的地址不能用作后续重拨候选
    pub channels: usize, // 一个 Grant 计一次，克隆不重复计数
    pub spec: SourceSpec,
    pub stats: SourceStats,
    pub blocked: Option<Instant>,
    pub failures: HashMap<Route, (u32, Instant)>,
}
impl Binding {
    pub fn block_until(&mut self, until: Instant) {
        self.blocked = Some(self.blocked.map_or(until, |prev| prev.max(until)));
    }
    pub fn eligible(&self) -> Result<()> {
        let now = Instant::now();
        if now >= self.spec.expires {
            return Err(NetworkError::Stale);
        }
        if let Some(until) = self.blocked.filter(|t| *t > now) {
            return Err(NetworkError::RetryAt(until));
        }
        Ok(())
    }
    pub fn fail(&mut self, route: Route, base: Duration, attempt: AttemptId) {
        let n = self
            .failures
            .get(&route)
            .map_or(0, |(n, _)| n.saturating_add(1))
            .min(6);
        // 用独立随机种子错开同一网络恢复时各来源的重试。时间溢出时保守退避至来源过期。
        let jitter = RandomState::new().hash_one(attempt) % 501;
        let delay = base.saturating_mul(1 << n);
        let delta = delay / 2 + (delay / 1000).saturating_mul(jitter as u32);
        let until = Instant::now()
            .checked_add(delta.max(Duration::from_nanos(1)))
            .unwrap_or(self.spec.expires);
        self.failures.insert(route, (n + 1, until));
    }
}

fn known(a: &Endpoint, b: &Endpoint) -> bool {
    match (a, b) {
        (
            Endpoint::Bt {
                verified: Some(x), ..
            },
            Endpoint::Bt {
                verified: Some(y), ..
            },
        ) => x == y,
        (
            Endpoint::Ed2k {
                verified: Some(x), ..
            },
            Endpoint::Ed2k {
                verified: Some(y), ..
            },
        ) => x == y,
        _ => false,
    }
}
impl Network {
    // 已关闭的临时入站来源不能长期占用任务的来源上限，仍有在途引用时保留。
    pub(super) fn retire_incoming(&self, source: Source) {
        let mut s = self.inner.lock().unwrap();
        let Some(b) = s.sources.get_mut(&source) else {
            return;
        };
        b.temporary = true;
        if b.channels == 0 {
            s.sources.remove(&source);
        }
    }

    pub(crate) fn register(
        &self,
        task: TaskId,
        protocol: Protocol,
        mut spec: SourceSpec,
        authorized_private: bool,
        kind: Registration,
    ) -> Result<Source> {
        let mut s = self.inner.lock().unwrap();
        let limits = s.limits()?;
        s.sweep();
        if spec.epoch != s.epoch {
            return Err(NetworkError::Stale);
        }
        if s.private_torrents.contains(&task) != authorized_private {
            return Err(NetworkError::Policy);
        }
        if protocol != Protocol::Http
            && s.privacy
                .get(&task)
                .is_some_and(|private| *private != spec.private)
        {
            return Err(Error::Conflict.into());
        }
        if protocol != spec.endpoint.protocol()
            || spec.expires <= Instant::now()
            || spec.routes.len() > limits.routes
            || spec.routes.iter().any(|r| {
                !address_ok(r.address)
                    || match r.path {
                        Path::Tcp => false,
                        Path::Utp => protocol != Protocol::Bt,
                        Path::ServerCallback => !matches!(
                            spec.endpoint,
                            Endpoint::Ed2k {
                                server: Some(_),
                                ..
                            }
                        ),
                        Path::UdpCallback | Path::Buddy => protocol != Protocol::Ed2k,
                        Path::Assisted => true,
                    }
            })
        {
            return Err(Error::InvalidInput.into());
        }
        if let Endpoint::Http { authority, .. } = &spec.endpoint
            && (authority.is_empty()
                || authority.contains(['@', '/', '?', '#'])
                || authority.chars().any(char::is_whitespace))
        {
            return Err(Error::InvalidInput.into());
        }
        if protocol != Protocol::Http && !s.policy.p2p {
            return Err(NetworkError::Policy);
        }
        if protocol == Protocol::Http
            || spec.private
            || spec
                .invitation
                .as_ref()
                .is_some_and(|i| i.epoch != spec.epoch)
        {
            spec.invitation = None;
        }
        if spec.routes.is_empty() && spec.invitation.is_none() {
            return Err(Error::InvalidInput.into());
        }
        spec.routes.sort_by_key(|r| (r.path, r.address));
        spec.routes.dedup();
        // 只有内建的、单地址的独占拨号可按候选计费。协调路径仍有自己的临时授权。
        let target = if kind != Registration::Standard {
            match (&spec.endpoint, spec.routes.as_slice(), &spec.invitation) {
                (Endpoint::Bt { verified: None, .. }, [route], None) => Some(route.address),
                _ => return Err(Error::InvalidInput.into()),
            }
        } else {
            None
        };
        let mut peer = None;
        let mut blocked = None;
        let mut existing = None;
        for (&src, b) in &s.sources.bindings {
            let verified = known(&spec.endpoint, &b.spec.endpoint);
            if verified {
                peer = src.peer;
                blocked = blocked.max(b.blocked);
            }
            if src.task != task || kind != b.kind || b.spec.endpoint != spec.endpoint {
                continue;
            }
            if let Some(address) = target
                && b.spec
                    .routes
                    .first()
                    .is_some_and(|route| route.address == address)
            {
                peer = src.peer;
                blocked = blocked.max(b.blocked);
            }
            if spec.scope == b.spec.scope
                && (protocol == Protocol::Http || verified || b.spec.routes == spec.routes)
            {
                existing = Some(src);
                break;
            }
        }
        if let Some(src) = existing {
            let b = s.sources.get_mut(&src).ok_or(NetworkError::Stale)?;
            if b.spec.private != spec.private || b.spec.invitation != spec.invitation {
                return Err(Error::Conflict.into());
            }
            // HTTP 每轮重新解析并执行地址策略，不能保留旧 DNS 记录绕过新策略。
            let mut routes = if protocol == Protocol::Http {
                Vec::new()
            } else {
                b.spec.routes.clone()
            };
            routes.extend(spec.routes);
            routes.sort_by_key(|r| (r.path, r.address));
            routes.dedup();
            if routes.len() > limits.routes {
                return Err(NetworkError::Capacity);
            }
            b.spec.routes = routes;
            b.failures.retain(|route, _| b.spec.routes.contains(route));
            b.spec.expires = b.spec.expires.max(spec.expires);
            return Ok(src);
        }
        let quota = &s.sources.quota;
        if let (Some(_), Some(candidate)) = (target, peer) {
            // 一种寻址版本至多登记 TCP、普通 µTP 和协调 µTP 各一条。
            let paths = quota.paths.get(&candidate).ok_or(NetworkError::Stale)?;
            if limits.sources == 0 || *paths >= limits.routes.min(3) {
                return Err(NetworkError::Capacity);
            }
        } else if quota.tasks.get(&task).copied().unwrap_or_default() >= limits.sources {
            return Err(NetworkError::Capacity);
        }
        let serial = next_id()?;
        let peer = if protocol == Protocol::Http {
            None
        } else {
            Some(peer.unwrap_or(PeerRef {
                protocol,
                id: PeerId(NonZeroU64::new(serial).ok_or(Error::IdExhausted)?),
            }))
        };
        let source = Source {
            serial,
            task,
            protocol,
            peer,
        };
        if protocol != Protocol::Http {
            s.privacy.insert(task, spec.private);
        }
        s.expiry.note(spec.expires);
        s.sources.insert(
            source,
            Binding {
                kind,
                temporary: false,
                channels: 0,
                spec,
                stats: SourceStats::default(),
                blocked,
                failures: HashMap::new(),
            },
        );
        Ok(source)
    }

    /// 列出当前任务的独立来源授权。BT 同候选可有多条路径，按 Usage::sources 查询名额占用。
    pub fn sources(&self, task: TaskId) -> Vec<Source> {
        let mut s = self.inner.lock().unwrap();
        s.sweep();
        let mut out: Vec<_> = s
            .sources
            .bindings
            .keys()
            .filter(|src| src.task == task)
            .copied()
            .collect();
        out.sort_by_key(|src| src.serial);
        out
    }
    /// 查询同一可信节点关联的任务，不跨协议合并。
    pub fn tasks(&self, peer: PeerRef) -> Vec<TaskId> {
        let mut s = self.inner.lock().unwrap();
        s.sweep();
        let mut out: Vec<_> = s
            .sources
            .bindings
            .keys()
            .filter(|src| src.peer == Some(peer))
            .map(|src| src.task)
            .collect();
        out.sort_by_key(|id| (id.0, id.1));
        out.dedup();
        out
    }
    /// 获取计数快照，来源被清理后返回 None。
    pub fn stats(&self, source: Source) -> Option<SourceStats> {
        self.inner
            .lock()
            .unwrap()
            .sources
            .get(&source)
            .map(|b| b.stats)
    }
    /// 禁用指定节点至单调时间截止点，并停止其所有任务中的使用权。
    pub fn suspend(&self, peer: PeerRef, until: Instant) -> Result<()> {
        if until <= Instant::now() {
            return Err(Error::InvalidInput.into());
        }
        let mut s = self.inner.lock().unwrap();
        for (src, b) in &mut s.sources.bindings {
            if src.peer == Some(peer) {
                b.block_until(until);
            }
        }
        s.cancel_where(|u| u.source.peer == Some(peer));
        Ok(())
    }
    /// 撤销本任务的协助授权。终止协助尝试和协助通道，不动原生连接。
    pub fn revoke_assistance(&self, task: TaskId) -> Result<()> {
        let mut s = self.inner.lock().unwrap();
        if !s.sources.bindings.keys().any(|src| src.task == task) {
            return Err(Error::Missing.into());
        }
        s.disabled.insert(task);
        s.stop_assisted(Some(task));
        Ok(())
    }
}

impl State {
    pub(super) fn expire_sources(&mut self, now: Instant) {
        if !self.expiry.begin_sweep(now) {
            return;
        }
        // 仍在使用的过期来源会在最后一个通道退出时释放。
        self.sources
            .retain(|_, b| self.expiry.retain(b.spec.expires, now) || b.channels != 0);
    }

    pub(super) fn stop_assisted(&mut self, task: Option<TaskId>) {
        let s = self;
        let assisted: HashSet<_> = s
            .streams
            .iter()
            .filter_map(|(&id, u)| {
                (task.is_none_or(|id| id == u.source.task)
                    && (u.attempt.is_some_and(|a| {
                        s.pending.get(&a).is_some_and(|p| p.path == Path::Assisted)
                    }) || u
                        .connection
                        .is_some_and(|c| s.live.get(&c).is_some_and(|c| c.path == Path::Assisted))))
                .then_some(id)
            })
            .collect();
        s.cancel_where(|u| assisted.contains(&u.id));
    }
}
