//! 一个实例只有一个调度循环。暂停保留通告时钟，换网重建授权，元数据绑定保留原会话。
use super::{
    Approval, Bound, BtConfig, BtState, Status,
    peers::{Key, Peers, Transport},
};
use crate::{
    Download, EngineHandle, Error, TaskId,
    bt::{
        BtError, Metadata, Swarm, bt_log, dht,
        discovery::{Failure, Session, Source},
        tracker,
    },
    network::{Limits, NetworkError},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

type Result<T> = std::result::Result<T, Failure>;
use Failure::Peer;

struct Context {
    h: EngineHandle,
    id: TaskId,
    limits: Limits,
    config: Arc<BtConfig>,
    status: watch::Sender<Status>,
}

impl Context {
    fn publish(&self, state: BtState) {
        if self.status.send_if_modified(|s| {
            let changed = s.state != state;
            s.state = state;
            changed
        }) {
            bt_log!("task.state task={} state={state:?}", self.id.1);
        }
    }

    fn error(&self, error: Failure) {
        if self.status.borrow().last_error != Some(error) {
            if let Peer(BtError::Network(NetworkError::RetryAt(at))) = error {
                bt_log!(
                    "peer.backoff task={} retry_ms={}",
                    self.id.1,
                    at.saturating_duration_since(Instant::now()).as_millis()
                );
            } else {
                bt_log!("task.error task={} error={error:?}", self.id.1);
            }
        }
        self.status.send_modify(|s| s.last_error = Some(error));
    }

    async fn state(&self) -> Result<BtState> {
        let v = match self.h.snapshot(self.id).await {
            Err(Error::Missing) => return Ok(BtState::Removed),
            r => r.map_err(|e| Peer(e.into()))?,
        };
        let t = v.task;
        if v.paused_or_deleting() {
            return Ok(BtState::Paused);
        }
        let session = self
            .h
            .management()
            .session()
            .await
            .map_err(|e| Peer(e.into()))?;
        if !session.online {
            return Ok(BtState::Offline);
        }
        if self.status.borrow().metadata.is_some() {
            return Ok(BtState::AwaitingLayout);
        }
        let done = t.download == Download::Completed;
        if t.sharing_finished() {
            return Ok(BtState::Completed);
        }
        if peer_blocked(&self.h, self.id, &t, session.slots, self.limits) {
            return Ok(BtState::Blocked);
        }
        Ok(if done {
            BtState::Seeding
        } else if t.selected_size.is_some() {
            BtState::Downloading
        } else {
            BtState::Resolving
        })
    }

    async fn activate(&self, bound: &Bound, session: &mut Session) -> Result<()> {
        let (v1, v2, private) = match bound {
            Bound::Pending(t) => (t.magnet().info_hash_v1(), t.magnet().info_hash_v2(), false),
            Bound::Files(t) => (
                t.torrent().info_hash_v1(),
                t.torrent().info_hash_v2(),
                t.torrent().is_private(),
            ),
        };
        let enabled = session.enabled();
        let swarms = [v1.map(|_| Swarm::V1), v2.map(|_| Swarm::V2)];
        for swarm in swarms.into_iter().flatten() {
            if let Some(client) = &self.config.tracker
                && !enabled.contains(&Source::Tracker(swarm))
            {
                match session.enable_tracker(client, swarm) {
                    Err(e @ Failure::Tracker(tracker::Failure::Untrusted))
                        if self.config.dht.is_some() =>
                    {
                        self.error(e)
                    }
                    r => r?,
                }
            }
            // 私有混合种子只维护一条受信 Tracker 授权链，v1 握手仍可升级。
            if private {
                break;
            }
            if let Some(dht) = &self.config.dht
                && !enabled.contains(&Source::Dht(swarm))
            {
                let result = match dht.node(&self.h).await {
                    Ok(node) => session.enable_dht(&node, swarm),
                    Err(error) => Err(Failure::Dht(error)),
                };
                if let Err(error) = result {
                    if !session.enabled().contains(&Source::Tracker(swarm)) {
                        return Err(error);
                    }
                    // DHT 端口暂不可用时仍可走已授权的站点，下次激活时再尝试绑定。
                    self.error(error);
                }
            }
        }
        if matches!(bound, Bound::Files(_))
            && let Some(pex) = &self.config.pex
            && !enabled.contains(&Source::Pex)
        {
            session.enable_pex(pex.clone()).await.map_err(Peer)?;
        }
        Ok(())
    }
}

use super::super::jobs::{Changes, peer_blocked};

pub(super) struct Driver {
    context: Context,
    bound: Bound,
    session: Session,
    incoming: mpsc::Receiver<Approval>,
    stop: CancellationToken,
}

impl Bound {
    fn session(&self, config: &BtConfig) -> Session {
        let id = config.connection.peer_id;
        match self {
            Self::Files(t) => Session::new(t, id),
            Self::Pending(t) => Session::public_magnet(t, id),
        }
    }
}

impl Driver {
    pub(super) fn new(
        h: EngineHandle,
        limits: Limits,
        bound: Bound,
        config: Arc<BtConfig>,
        status: watch::Sender<Status>,
        incoming: mpsc::Receiver<Approval>,
        stop: CancellationToken,
    ) -> Self {
        let session = bound.session(&config);
        let context = Context {
            h,
            id: bound.id(),
            limits,
            config,
            status,
        };
        Self {
            context,
            bound,
            session,
            incoming,
            stop,
        }
    }

    pub(super) async fn run(mut self) -> BtState {
        let stop = self.stop.clone();
        let state = tokio::select! {
            biased;
            _ = stop.cancelled() => {
                // 主动退出仅给已启动的站点一次有限的停止机会，不为未启动的来源拨号。
                let deadline = Instant::now() + Duration::from_secs(1);
                for source in self.session.enabled() {
                    if let Source::Tracker(swarm) = source {
                        let _ = self.session.stop_tracker(swarm, deadline).await;
                    }
                }
                BtState::Closed
            }
            result = self.drive() => match result {
                Ok(()) | Err(Peer(BtError::Kernel(Error::Missing))) => BtState::Removed,
                Err(e) => BtState::Failed(e),
            }
        };
        bt_log!("task.exit task={} state={state:?}", self.context.id.1);
        state
    }

    async fn drive(&mut self) -> Result<()> {
        let ctx = &self.context;
        let mut changed = Changes::new(&ctx.h);
        let mut epoch = ctx.h.network().epoch();
        let mut metadata = None;
        let mut preferred = None;
        loop {
            let state = ctx.state().await?;
            if state == BtState::Removed {
                return Ok(());
            }
            if epoch != ctx.h.network().epoch() || state == BtState::Completed {
                preferred = None;
                self.session = self.bound.session(&ctx.config);
                epoch = ctx.h.network().epoch();
            }
            ctx.publish(state);
            if ctx.status.borrow().metadata.is_some() {
                let approval = tokio::select! {
                    r = changed.changed() => { r.map_err(|e| Peer(e.into()))?; continue; }
                    Some(approval) = self.incoming.recv() => approval,
                };
                match bind(&mut self.session, ctx, &mut metadata, approval.entries).await {
                    Ok(task) => {
                        bt_log!(
                            "layout.bound task={} entries={}",
                            ctx.id.1,
                            task.torrent().files().len()
                        );
                        self.bound = Bound::Files(task);
                        ctx.status.send_modify(|s| {
                            s.metadata = None;
                            s.state = BtState::Queued;
                        });
                        // 首个成功回执生效。并发提交的第二份授权也必须收到确定的结果。
                        self.incoming.close();
                        let _ = approval.reply.send(Ok(()));
                        while let Some(extra) = self.incoming.recv().await {
                            let _ = extra.reply.send(Err(Error::Conflict.into()));
                        }
                    }
                    Err(e) => {
                        let _ = approval.reply.send(Err(e));
                    }
                }
                continue;
            }
            if !matches!(
                state,
                BtState::Resolving | BtState::Downloading | BtState::Seeding
            ) {
                changed.changed().await.map_err(|e| Peer(e.into()))?;
                continue;
            }
            if state == BtState::Downloading
                && let Bound::Files(t) = &self.bound
            {
                match t.finish_if_ready().await {
                    Ok(true) => continue,
                    Err(BtError::Kernel(Error::Paused | Error::Deleting | Error::Completed)) => {
                        continue;
                    }
                    Err(e) => return Err(Peer(e)),
                    Ok(false) => {}
                }
            }
            let result = Self::active(
                ctx,
                &self.bound,
                &mut self.session,
                epoch,
                &mut changed,
                &mut preferred,
            )
            .await;
            match result {
                Ok(Some(m)) => {
                    let bytes = m.shared_bytes();
                    let files = m.torrent().files();
                    bt_log!(
                        "metadata.verified task={} bytes={} files={} padding={} piece_bytes={}",
                        ctx.id.1,
                        bytes.len(),
                        files.iter().filter(|f| !f.padding).count(),
                        files.iter().filter(|f| f.padding).count(),
                        m.torrent().piece_length()
                    );
                    metadata = Some(m);
                    ctx.status.send_modify(|s| {
                        s.metadata = Some(bytes);
                        s.state = BtState::AwaitingLayout;
                    });
                }
                Ok(None) => {}
                Err(e) if epoch != ctx.h.network().epoch() || temporary(e) => {
                    ctx.error(e);
                    tokio::select! {
                        r = changed.changed() => r.map_err(|e| Peer(e.into()))?,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn active(
        ctx: &Context,
        bound: &Bound,
        session: &mut Session,
        epoch: u64,
        changed: &mut Changes,
        preferred: &mut Option<Key>,
    ) -> Result<Option<Metadata>> {
        ctx.activate(bound, session).await?;
        let transport = match &ctx.config.utp {
            Some(port) if port.tcp_first => {
                Transport::TcpFirst(port.clone(), Arc::new(ctx.h.clone()))
            }
            Some(port) => Transport::Utp(port.endpoint(&ctx.h).await.map_err(Peer)?),
            None => Transport::Tcp,
        };
        let mut live = session.live().map_err(Peer)?;
        let mut peers = Peers::new(
            ctx.id,
            ctx.limits,
            epoch,
            transport,
            matches!(bound, Bound::Pending(_)),
            preferred,
        );
        loop {
            let state = ctx.state().await?;
            if ctx.h.network().epoch() != epoch {
                return Ok(None);
            }
            // stopped 的回包可能晚于重新允许分享的命令。只替换已结束的会话，
            // 其它寻址版本仍保留各自的重询期限。
            if !live.retired.is_empty()
                && (state != BtState::Completed || !live.has_tracker() && !peers.busy())
            {
                let retired = std::mem::take(&mut live.retired);
                drop(live);
                for source in retired {
                    session.disable(source);
                }
                return Ok(None);
            }
            let wake = match state {
                BtState::Resolving | BtState::Downloading | BtState::Seeding => {
                    ctx.publish(state);
                    peers.fill(&live, &ctx.config, &ctx.h)
                }
                // 已启动的站点按协议顺序通告 completed、stopped。停止期间不再发起新拨号。
                BtState::Completed if live.has_tracker() || peers.busy() => {
                    ctx.publish(state);
                    None
                }
                BtState::Blocked if peers.busy() => {
                    // 收紧名额只影响新准入。已有连接继续独立核对上下行权限。
                    ctx.publish(state);
                    None
                }
                _ => return Ok(None),
            };
            tokio::select! {
                r = changed.changed() => r.map_err(|e| Peer(e.into()))?,
                event = live.changed() => {
                    match event {
                        Ok(_) | Err(Failure::Tracker(tracker::Failure::Closed) | Failure::Dht(dht::Failure::Closed)) => {}
                        Err(error) => ctx.error(error),
                    }
                }
                result = peers.finished() => match result {
                    Ok(Some(metadata)) => return Ok(Some(metadata)),
                    Err(e @ BtError::Kernel(Error::FileChanged | Error::InvalidStore | Error::Storage))
                        | Err(e @ BtError::HashConflict(_)) => return Err(Peer(e)),
                    Err(e) => ctx.error(Peer(e)),
                    Ok(None) => {}
                },
                _ = async { if let Some(t) = wake { sleep_until(t).await } }, if wake.is_some() => {}
            }
        }
    }
}

fn temporary(failure: Failure) -> bool {
    matches!(
        failure,
        Failure::Dht(
            dht::Failure::Network(NetworkError::Capacity | NetworkError::Stale)
                | dht::Failure::Closed
        ) | Peer(
            BtError::Cancelled | BtError::Network(NetworkError::Stale | NetworkError::Capacity)
        )
    )
}

// 失败后仍保留原最小种子，允许重新批准布局，无需再向对端获取。
async fn bind(
    session: &mut Session,
    ctx: &Context,
    metadata: &mut Option<Metadata>,
    entries: Vec<crate::storage::Entry>,
) -> std::result::Result<crate::bt::Task, BtError> {
    let verified = if let Some(m) = metadata.take() {
        m
    } else {
        let bytes = ctx
            .status
            .borrow()
            .metadata
            .clone()
            .ok_or(Error::Conflict)?;
        tokio::task::spawn_blocking(move || Metadata::parse(bytes))
            .await
            .map_err(|_| Error::Closed)??
    };
    session.bind(verified, entries).await
}
