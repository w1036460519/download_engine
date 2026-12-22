//! 一个实例只有一个调度循环。暂停保留通告时钟，换网重建授权，元数据绑定保留原会话。
use super::{
    Approval, Bound, BtConfig, BtState, Status,
    peers::{PeerPool, Peers, Transport},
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

    // 删除意图也会使任务显示为暂停。此时控制器已禁止更新断点，不能把正常
    // 删除期间的写入冲突报告成 Peer 故障。显式修改 Tracker 仍返回真实错误。
    async fn flush_paused(&self) {
        let Some(plan) = self.h.bt.trackers.get(self.id) else {
            return;
        };
        if self.removing().await {
            return;
        }
        if let Err(e) = plan.flush(&self.h, self.id).await {
            if matches!(e, Error::Missing | Error::Conflict) && self.removing().await {
                return;
            }
            self.error(Peer(e.into()));
        }
    }

    async fn removing(&self) -> bool {
        match self.h.snapshot(self.id).await {
            Ok(view) => view.task.deleting,
            Err(e) => e == Error::Missing,
        }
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
            let mut pex = pex.clone();
            let punches = if let Some(utp) = &self.config.utp {
                pex.port = utp.exchange_port(pex.port).await;
                Some(utp.allow_invites)
            } else {
                None
            };
            session
                .enable_peer_exchange(pex, punches)
                .await
                .map_err(Peer)?;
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
        let h = self.context.h.clone();
        let id = self.context.id;
        let plan = h.bt.trackers.get(id).expect("registered BT task");
        let checkpoints = async {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                if let Err(e) = plan.flush(&h, id).await {
                    bt_log!("tracker.checkpoint task={} error={e:?}", id.1);
                }
            }
        };
        let state = tokio::select! {
            biased;
            _=checkpoints=>unreachable!(),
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
        plan.changed();
        if state != BtState::Removed
            && let Err(e) = plan.flush(&h, id).await
        {
            bt_log!("tracker.checkpoint task={} error={e:?}", id.1);
        }
        h.bt.trackers.forget(id);
        bt_log!("task.exit task={} state={state:?}", self.context.id.1);
        state
    }

    async fn drive(&mut self) -> Result<()> {
        let ctx = &self.context;
        let mut changed = Changes::new(&ctx.h);
        let mut epoch = ctx.h.network().epoch();
        let mut metadata = None;
        let mut pool = PeerPool::default();
        loop {
            let state = ctx.state().await?;
            if state == BtState::Removed {
                return Ok(());
            }
            if epoch != ctx.h.network().epoch() || state == BtState::Completed {
                if epoch != ctx.h.network().epoch()
                    && let Some(plan) = ctx.h.bt.trackers.get(ctx.id)
                {
                    plan.network_changed();
                }
                pool = PeerPool::default();
                self.session = self.bound.session(&ctx.config);
                epoch = ctx.h.network().epoch();
            }
            ctx.publish(state);
            if state == BtState::Paused {
                ctx.flush_paused().await;
            }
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
                        if let Some(plan) = ctx.h.bt.trackers.get(ctx.id) {
                            let meta = task.torrent();
                            plan.promote([
                                meta.info_hash_v1().is_some(),
                                meta.info_hash_v2().is_some(),
                            ]);
                        }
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
                        // 落库前的错误允许用户修正选择。落库后已不能再分配路径，
                        // 驱动提升失败必须退出，让宿主按原布局重新授权。
                        if ctx
                            .h
                            .snapshot(ctx.id)
                            .await
                            .map_err(|err| Peer(err.into()))?
                            .task
                            .selected_size
                            .is_some()
                        {
                            return Err(Peer(e));
                        }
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
                &mut pool,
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
        pool: &mut PeerPool,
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
            pool,
        );
        peers.refresh(&live);
        loop {
            let state = ctx.state().await?;
            if ctx.h.network().epoch() != epoch {
                return Ok(None);
            }
            // 丢弃发现等待会取消在途通告和查询，但保留站点时钟及候选授权。
            // Peer future 必须继续被轮询，才能释放窗口、读取 EOF 和响应强制关闭。
            if state == BtState::Paused {
                drop(live);
                ctx.publish(state);
                ctx.flush_paused().await;
                if matches!(bound, Bound::Pending(_)) {
                    return Ok(None);
                }
                loop {
                    if !peers.busy() || ctx.h.network().epoch() != epoch {
                        return Ok(None);
                    }
                    let state = ctx.state().await?;
                    if state != BtState::Paused {
                        if !matches!(
                            state,
                            BtState::Downloading | BtState::Seeding | BtState::Blocked
                        ) {
                            return Ok(None);
                        }
                        break;
                    }
                    tokio::select! {
                        r=changed.changed()=>r.map_err(|e|Peer(e.into()))?,
                        result=peers.finished(true)=>{
                            if let Err(e @ (BtError::Kernel(Error::FileChanged|Error::InvalidStore|Error::Storage)|BtError::HashConflict(_)))=result { return Err(Peer(e)); }
                        }
                    }
                }
                live = session.live().map_err(Peer)?;
                peers.refresh(&live);
                continue;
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
                    peers.fill(&ctx.config, &ctx.h)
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
                    peers.refresh(&live);
                    match event {
                        Ok(_) | Err(Failure::Tracker(tracker::Failure::Closed) | Failure::Dht(dht::Failure::Closed)) => {}
                        Err(error) => ctx.error(error),
                    }
                }
                result = peers.finished(false) => match result {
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
