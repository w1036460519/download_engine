//! 每个发现来源至多一个等待。其它来源到达、Peer 退出或管理查询不会重发在途通告。
use super::{Active, Driver, Failure, Peer, Report, Session, Source};
use crate::bt::{Result, dht, tracker};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{collections::BTreeMap, time::Duration};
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
            Self::Pex(p) => p.peers(),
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
    batches: BTreeMap<Source, Vec<Peer>>,
    pending: FuturesUnordered<Pending<'a>>,
    pub(crate) retired: Vec<Source>,
}

impl Session {
    pub(crate) fn live(&mut self) -> Result<Live<'_>> {
        let mut live = Live {
            active: &self.active,
            batches: BTreeMap::new(),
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
    pub(crate) fn has_tracker(&self) -> bool {
        self.batches.keys().any(|s| matches!(s, Source::Tracker(_)))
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
