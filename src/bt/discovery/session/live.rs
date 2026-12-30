//! 每个发现来源至多一个等待。其它来源到达、Peer 退出或管理查询不会重发在途通告。
use super::{Active, Driver, Failure, Peer, Report, Session, Source};
use crate::bt::{Magnet, PeerPolicy, Result, bt_log, dht, discovery::Grant, tracker};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use tokio::time::{Instant, sleep};

impl Driver {
    pub(super) async fn advance(
        &mut self,
        deadline: Instant,
    ) -> std::result::Result<Report, Failure> {
        match self {
            Self::Tracker(t) => {
                let r = t.next(deadline).await.map_err(Failure::Tracker)?;
                Ok(Report::Tracker {
                    event: r.event,
                    next: r.next,
                })
            }
            Self::Dht(d) => {
                let r = d.next(deadline).await.map_err(Failure::Dht)?;
                d.candidates = r.peers;
                Ok(Report::Dht {
                    responses: r.responses,
                    announced: r.announced,
                    next: r.next,
                })
            }
            Self::Pex(p) => {
                p.next(deadline).await.map_err(Failure::Peer)?;
                Ok(Report::Pex)
            }
        }
    }

    fn candidates(&self) -> Result<Vec<Peer>> {
        match self {
            Self::Tracker(t) => Ok(t.candidates.clone()),
            Self::Dht(d) => Ok(d.candidates.clone()),
            Self::Pex(p) => p.candidates(true),
        }
    }
}

type Event = std::result::Result<Report, Failure>;
type Pending<'a> = BoxFuture<'a, (Source, &'a mut Driver, Event)>;

// 上一站刚返回、下一次轮询还没开始时也可能暂停或切换到文件绑定。
struct Waiting<'a>(Option<&'a mut Driver>);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(Driver::Tracker(t)) = self.0.take() {
            t.cancel_pending();
        }
    }
}
fn next(source: Source, driver: &mut Driver, retry: bool) -> Pending<'_> {
    let mut waiting = Waiting(Some(driver));
    Box::pin(async move {
        // 正常重询和站点退避由各自会话计时。立即返回的本地错误也不能导致忙循环。
        if retry {
            sleep(Duration::from_secs(1)).await;
        }
        // 覆盖 Tracker 允许的最长七天间隔，避免普通等待被误记为请求超时。
        let driver = waiting.0.take().unwrap();
        let result = driver
            .advance(Instant::now() + Duration::from_secs(8 * 24 * 3600))
            .await;
        (source, driver, result)
    })
}

pub(crate) struct Live<'a> {
    active: &'a Active,
    explicit: Option<&'a tokio_util::sync::CancellationToken>,
    batches: BTreeMap<Source, Vec<Peer>>,
    pending: FuturesUnordered<Pending<'a>>,
    pub(crate) retired: Vec<Source>,
}

/// 本次运行的直接拨号地址。恢复记录和磁链提示均需当前网络和宿主重新授权。
pub(crate) struct ExplicitPeers {
    addresses: Box<[SocketAddr]>,

    allow: PeerPolicy,
}

impl ExplicitPeers {
    pub(crate) fn new(magnet: &Magnet, allow: PeerPolicy) -> Self {
        Self {
            addresses: magnet.peers().into(),

            allow,
        }
    }

    pub(crate) fn restored(
        pool: &crate::bt::resume::PeerPool,
        hints: Option<&Self>,
        allow: PeerPolicy,
    ) -> Option<Self> {
        if pool.peers.is_empty() {
            return None;
        }
        let mut addresses: Vec<_> = pool.peers.iter().map(|p| p.addr).collect();
        if let Some(hints) = hints {
            addresses.extend(
                hints
                    .addresses
                    .iter()
                    .copied()
                    .filter(|&addr| pool.find(addr).is_none()),
            );
        }
        Some(Self {
            addresses: addresses.into_boxed_slice(),
            allow,
        })
    }

    pub(crate) fn allowed(&self) -> bool {
        self.addresses.iter().any(|&a| (self.allow)(a))
    }
}

impl Session {
    /// 复用网络授权。仅禁用 P2P 时网络代号可能不变，重新启用仍需重新签发。
    fn explicit_batches(&mut self, hints: &ExplicitPeers) -> BTreeMap<Source, Vec<Peer>> {
        let mut batches = BTreeMap::new();
        if self.owner.private() {
            return batches;
        }
        let network = self.owner.handle().network();
        if self
            .explicit
            .as_ref()
            .is_none_or(|(epoch, token)| *epoch != network.epoch() || token.is_cancelled())
        {
            self.explicit = Some(network.bt_grant());
        }
        let (epoch, session) = self.explicit.as_ref().unwrap();
        {
            let source = Source::Explicit;
            let mut peers = Vec::new();
            for &address in &hints.addresses {
                if !(hints.allow)(address) {
                    continue;
                }
                peers.push(Peer::new(
                    self.owner.clone(),
                    address,
                    *epoch,
                    self.local,
                    Grant {
                        invitation: None,
                        source,
                        remote: None,
                        until: None,
                        session: session.clone(),
                        referral: None,
                        allow: hints.allow.clone(),
                    },
                ));
            }
            bt_log!(
                "direct.peers task={} hints={} authorized={}",
                self.owner.id().1,
                hints.addresses.len(),
                peers.len()
            );
            batches.insert(source, peers);
        }
        batches
    }

    pub(crate) fn live(&mut self, hints: Option<&ExplicitPeers>) -> Result<Live<'_>> {
        // 静态来源只贡献候选快照，无需等待请求。合并、去重、退避、名额和拨号均走普通 Peer 路径。
        let batches = hints.map(|h| self.explicit_batches(h)).unwrap_or_default();
        let mut live = Live {
            active: &self.active,
            explicit: self.explicit.as_ref().map(|(_, token)| token),
            batches,
            pending: FuturesUnordered::new(),
            retired: Vec::new(),
        };
        for (&source, driver) in &mut self.channels {
            live.batches.insert(source, driver.candidates()?);
            live.pending.push(next(source, driver, false));
        }
        Ok(live)
    }
}

impl Live<'_> {
    pub(crate) fn explicit_revoked(&self) -> bool {
        self.explicit.is_some_and(|token| token.is_cancelled())
    }

    pub(crate) fn has_tracker(&self) -> bool {
        self.batches.keys().any(|s| matches!(s, Source::Tracker))
    }

    // 每批只入池一次，避免旧快照重新引入刚淘汰的地址。保留来源键供 has_tracker 查询。
    pub(crate) fn take_updates(&mut self, epoch: u64, limit: usize) -> Vec<Peer> {
        let peers = self.peers(epoch, limit);
        for batch in self.batches.values_mut() {
            batch.clear();
        }
        peers
    }
    pub(crate) fn peers(&self, epoch: u64, limit: usize) -> Vec<Peer> {
        Session::merge(
            self.active,
            self.batches.values().map(Vec::as_slice).collect(),
            epoch,
            limit,
            true,
        )
    }

    pub(crate) async fn changed(&mut self) -> Event {
        let Some((source, driver, event)) = self.pending.next().await else {
            return std::future::pending().await;
        };
        match event {
            Ok(Report::Tracker { next: None, .. })
            | Err(
                Failure::Tracker(tracker::Failure::Closed) | Failure::Dht(dht::Failure::Closed),
            ) => {
                self.batches.remove(&source);
                self.retired.push(source);
            }
            _ => {
                if event.is_ok() {
                    self.batches
                        .insert(source, driver.candidates().unwrap_or_default());
                }
                self.pending.push(next(source, driver, event.is_err()));
            }
        }
        event
    }
}
