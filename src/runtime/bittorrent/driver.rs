//! 一个实例只有一个调度循环。暂停保留通告时钟，换网重建授权，元数据绑定保留原会话。
use super::{Approval, Attachment, Bound, BtConfig, BtState, Status, peers::Peers};
use crate::{
    Download, EngineHandle, Error, TaskId,
    bt::{
        BtError, Metadata, bt_log, dht,
        discovery::{ExplicitPeers, Failure, Report, Session, Source},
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
    peer_slots: Arc<tokio::sync::Semaphore>,
    config: Arc<BtConfig>,
    explicit: Option<ExplicitPeers>,
    status: watch::Sender<Status>,
}

impl Context {
    fn publish(&self, state: BtState) {
        if self.status.send_if_modified(|s| {
            let changed = s.state != state;
            s.state = state;
            changed
        }) {
            self.h.events.publish();
            crate::diagnostics::bt(self.id, "state", false, format_args!("state={state:?}"));
            bt_log!("task.state task={} state={state:?}", self.id.1);
        }
    }

    fn error(&self, error: Failure) {
        let changed = self
            .status
            .send_if_modified(|s| s.last_error.replace(error) != Some(error));
        if changed {
            self.h.events.publish();
        }
        // 相邻 Peer 可能因同一原因失败。逐次记录实际失败，状态不变时无需重复刷新界面。
        if let Peer(BtError::Network(NetworkError::RetryAt(at))) = error {
            bt_log!(
                "peer.backoff task={} retry_ms={}",
                self.id.1,
                at.saturating_duration_since(Instant::now()).as_millis()
            );
        } else if !temporary(error) && (changed || matches!(error, Peer(_))) {
            crate::diagnostics::bt(self.id, "bt_error", true, format_args!("reason={error:?}"));
            bt_log!("task.error task={} error={error:?}", self.id.1);
        }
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

    async fn state(&self) -> Result<(BtState, bool)> {
        let v = match self.h.snapshot(self.id).await {
            Err(Error::Missing) => return Ok((BtState::Removed, false)),
            r => r.map_err(|e| Peer(e.into()))?,
        };
        let t = v.task;
        let pending = v.needs_prepare && t.selected_size.is_some();
        let decision = |state| Ok((state, pending));
        if v.paused_or_deleting() {
            return decision(BtState::Paused);
        }
        let session = self
            .h
            .management()
            .session()
            .await
            .map_err(|e| Peer(e.into()))?;
        if !session.online {
            return decision(BtState::Offline);
        }
        if self.status.borrow().metadata.is_some() {
            return decision(BtState::AwaitingLayout);
        }
        let done = t.download == Download::Completed;
        if t.sharing_finished() {
            return decision(BtState::Completed);
        }
        if peer_blocked(&self.h, self.id, &t, session.slots, self.limits) {
            return decision(BtState::Blocked);
        }
        if pending {
            return decision(BtState::Queued);
        }
        decision(if done {
            BtState::Seeding
        } else if t.selected_size.is_some() {
            BtState::Downloading
        } else {
            BtState::Resolving
        })
    }

    // 首次启动和保留连接的暂停恢复共用准入检查。只有控制器标记的待调度任务
    // 才检查输出。缺失文件可能把做种改为下载，须用新快照重新判断方向和额度。
    async fn schedule(&self) -> Result<(BtState, bool)> {
        let (state, pending) = self.state().await?;
        if state != BtState::Queued {
            return Ok((state, pending));
        }
        match self.h.management().prepare_task(self.id).await {
            Ok(()) | Err(Error::Paused | Error::Deleting) => self.state().await,
            Err(Error::Busy | Error::Draining) => Ok((BtState::Queued, true)),
            Err(e) => Err(Peer(e.into())),
        }
    }

    async fn activate(
        &self,
        bound: &Bound,
        session: &mut Session,
        hints: Option<&ExplicitPeers>,
    ) -> Result<()> {
        let private = matches!(bound,Bound::Files(t) if t.torrent().is_private());

        let enabled = session.enabled();
        let explicit = !private && hints.is_some_and(ExplicitPeers::allowed);
        {
            if let Some(client) = &self.config.tracker
                && !enabled.contains(&Source::Tracker)
            {
                match session.enable_tracker(client) {
                    Err(e @ Failure::Tracker(tracker::Failure::Untrusted))
                        if self.config.dht.is_some() || explicit =>
                    {
                        self.error(e)
                    }
                    r => r?,
                }
            }
            if private {
                return Ok(());
            }
            if let Some(dht) = &self.config.dht
                && !enabled.contains(&Source::Dht)
            {
                let result = match dht.node(&self.h).await {
                    Ok(node) => session.enable_dht(&node),
                    Err(error) => Err(Failure::Dht(error)),
                };
                if let Err(error) = result {
                    if !explicit && !session.enabled().contains(&Source::Tracker) {
                        return Err(error);
                    }
                    // DHT 端口暂不可用时仍可走已授权的站点，下次激活时再尝试绑定。
                    self.error(error);
                }
            }
        }
        if !private
            && matches!(bound, Bound::Files(_))
            && let Some(pex) = &self.config.pex
            && !enabled.contains(&Source::Pex)
        {
            session
                .enable_peer_exchange(pex.clone(), self.h.network().task_scoped())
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
    cached: Option<Metadata>,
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
        attachment: Attachment,
        config: Arc<BtConfig>,
        status: watch::Sender<Status>,
        incoming: mpsc::Receiver<Approval>,
        stop: CancellationToken,
    ) -> Self {
        let Attachment {
            bound,
            explicit,
            cached,
            ..
        } = attachment;
        let session = bound.session(&config);
        let context = Context {
            h,
            id: bound.id(),
            explicit,
            peer_slots: Arc::new(tokio::sync::Semaphore::new(
                limits
                    .per_task
                    .min(limits.connections)
                    .min(crate::network::BT_PEERS),
            )),
            limits,
            config,
            status,
        };
        Self {
            context,
            bound,
            cached,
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
                    bt_log!("bt.checkpoint task={} error={e:?}", id.1);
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
                    if let Source::Tracker = source {
                        let _ = self.session.stop_tracker(deadline).await;
                    }
                }
                BtState::Closed
            }
            result = self.drive(&plan) => match result {
                Ok(()) | Err(Peer(BtError::Kernel(Error::Missing))) => BtState::Removed,
                Err(e) => BtState::Failed(e),
            }
        };
        let _guard = h.bt.trackers.configure().await;
        plan.changed();
        if state != BtState::Removed
            && let Err(e) = plan.flush(&h, id).await
        {
            bt_log!("bt.checkpoint task={} error={e:?}", id.1);
        }
        h.bt.trackers.forget(id);
        if let BtState::Failed(reason) = state {
            crate::diagnostics::bt(id, "task_failed", true, format_args!("reason={reason:?}"));
        }
        bt_log!("task.exit task={} state={state:?}", self.context.id.1);
        state
    }

    async fn drive(&mut self, plan: &tracker::Plan) -> Result<()> {
        let ctx = &self.context;
        let mut changed = Changes::new(&ctx.h);
        let mut epoch = ctx.h.network().epoch();
        let mut metadata = self.cached.take();
        let mut handoff: Vec<Box<crate::bt::Handoff>> = vec![];
        let mut slot: Option<crate::network::DownloadSlot> = None;
        let mut paused = false;
        loop {
            let (state, _) = ctx.schedule().await?;
            if state == BtState::Removed {
                return Ok(());
            }
            let interrupted = slot.as_ref().is_some_and(|s| s.cancelled());
            if interrupted
                || epoch != ctx.h.network().epoch()
                || !matches!(state, BtState::AwaitingLayout | BtState::Downloading)
                || handoff.first().is_some_and(|p| p.expires <= Instant::now())
            {
                handoff.clear();
            }
            let was_paused = paused;
            paused = state == BtState::Paused;
            if interrupted || (paused && !was_paused && ctx.h.network().task_scoped()) {
                // 先销毁旧会话及其授权，再为下一次启动重建本轮通告时钟。
                self.session = self.bound.session(&ctx.config);
                plan.reset_schedules();
                if ctx.h.network().task_scoped()
                    && let Bound::Files(task) = &self.bound
                {
                    task.release_peer_sources();
                }
                slot = None;
            }
            if matches!(state, BtState::Resolving | BtState::Downloading) {
                if slot.is_none() {
                    slot = ctx.h.network().start_download(ctx.id, crate::Protocol::Bt);
                    if slot.is_none() {
                        ctx.publish(BtState::Queued);
                        changed.changed().await.map_err(|e| Peer(e.into()))?;
                        continue;
                    }
                }
            } else {
                slot = None;
            }
            if epoch != ctx.h.network().epoch() || state == BtState::Completed {
                if epoch != ctx.h.network().epoch() {
                    plan.network_changed();
                }
                self.session = self.bound.session(&ctx.config);
                epoch = ctx.h.network().epoch();
            }
            ctx.publish(state);
            if state == BtState::Queued {
                // 上一轮的写入或完成事务仍在释放。退回调度循环，避免持有旧连接等待自己。
                tokio::select! {
                    r = changed.changed() => r.map_err(|e| Peer(e.into()))?,
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
                continue;
            }
            if state == BtState::Paused {
                ctx.flush_paused().await;
            }
            if ctx.status.borrow().metadata.is_some() {
                let approval = tokio::select! {
                    r = changed.changed() => { r.map_err(|e| Peer(e.into()))?; continue; }
                    _ = async {if let Some(p)=handoff.first() {sleep_until(p.expires).await}},if !handoff.is_empty()=>{handoff.clear();continue;}
                    Some(approval) = self.incoming.recv() => approval,
                };
                match bind(&mut self.session, ctx, &mut metadata, approval.entries).await {
                    Ok(task) => {
                        bt_log!(
                            "layout.bound task={} entries={}",
                            ctx.id.1,
                            task.torrent().files().len()
                        );
                        crate::diagnostics::bt(
                            ctx.id,
                            "layout",
                            false,
                            format_args!("files={}", task.torrent().files().len()),
                        );
                        self.bound = Bound::Files(task);
                        ctx.status.send_modify(|s| {
                            s.metadata = None;
                            s.state = BtState::Queued;
                        });
                        ctx.h.events.publish();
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
            let storage_failure = async {
                match &self.bound {
                    Bound::Files(t) => t.write_failure().await,
                    Bound::Pending(_) => std::future::pending().await,
                }
            };
            let result = tokio::select! {
              e=storage_failure=>return Err(Peer(e)),
              r=Self::active(
                ctx,
                &self.bound,
                &mut self.session,
                epoch,
                &mut changed,
                plan,
                &mut slot,
                std::mem::take(&mut handoff),
            )=>r,
            };
            match result {
                Ok(Some(mut m)) => {
                    if ctx.config.pex.is_none() || ctx.h.network().task_scoped() {
                        handoff = std::mem::take(&mut m.handoff);
                    } else {
                        m.handoff.clear();
                    }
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
                    crate::diagnostics::bt(
                        ctx.id,
                        "metadata",
                        false,
                        format_args!("bytes={} files={}", bytes.len(), files.len()),
                    );
                    // 只有已验证的最小种子可以跨任务复用。缓存写入失败仍可完成本次显式绑定。
                    if let Err(e) = ctx
                        .h
                        .remember_metadata(ctx.id, m.torrent().identity(), bytes.clone())
                        .await
                    {
                        crate::diagnostics::bt(
                            ctx.id,
                            "metadata_cache_failed",
                            true,
                            format_args!("reason={e:?}"),
                        );
                        bt_log!("metadata.cache.write task={} error={e:?}", ctx.id.1);
                    }
                    metadata = Some(m);
                    ctx.status.send_modify(|s| {
                        s.metadata = Some(bytes);
                        s.state = BtState::AwaitingLayout;
                    });
                    ctx.h.events.publish();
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
        plan: &tracker::Plan,
        slot: &mut Option<crate::network::DownloadSlot>,
        handoff: Vec<Box<crate::bt::Handoff>>,
    ) -> Result<Option<Metadata>> {
        // 按当前阶段重新签发拨号授权，不能跨暂停或换网复用上轮候选。
        let restored = if ctx.h.network().task_scoped()
            && !matches!(bound, Bound::Files(t) if t.torrent().is_private())
        {
            ctx.config.direct_peer_policy().and_then(|allow| {
                ExplicitPeers::restored(&plan.peers.lock().unwrap(), ctx.explicit.as_ref(), allow)
            })
        } else {
            None
        };
        let hints = restored.as_ref().or(ctx.explicit.as_ref());
        let mut defaults = ctx.h.default_trackers.subscribe();
        if slot.is_some() {
            let urls = defaults.borrow_and_update().clone();
            plan.apply_defaults(&ctx.h, ctx.id, urls)
                .await
                .map_err(|e| Peer(e.into()))?;
        }
        ctx.activate(bound, session, hints).await?;
        let mut peers = Peers::new(
            ctx.id,
            &ctx.limits,
            epoch,
            matches!(bound, Bound::Pending(_)),
            plan,
            &ctx.peer_slots,
        );
        let mut pieces = match bound {
            Bound::Files(task) => Some(task.changes()),
            Bound::Pending(_) => None,
        };
        peers.handoff = handoff;
        let pool = peers.metadata.clone();
        let mut outcome=async {
        let mut live = session.live(restored.as_ref().or(ctx.explicit.as_ref())).map_err(Peer)?;
        drop(restored);
        peers.refresh(&mut live, bound, ctx.h.network().task_scoped());
        loop {
            let (state, pending) = ctx.schedule().await?;
            if ctx.h.network().epoch() != epoch || live.explicit_revoked() {
                return Ok(None);
            }
            if ctx.h.network().task_scoped() {
                if slot.as_ref().is_some_and(|s| s.cancelled()) || state == BtState::Paused {
                    return Ok(None);
                }
                if matches!(state, BtState::Completed | BtState::Seeding) {
                    *slot = None;
                } else if slot.is_none() {
                    return Ok(None);
                }
            }
            if matches!(state, BtState::Resolving | BtState::Downloading) && defaults.has_changed().unwrap_or(false) {
                let urls = defaults.borrow_and_update().clone();
                plan.apply_defaults(&ctx.h, ctx.id, urls).await.map_err(|e| Peer(e.into()))?;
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
                    if peers.is_empty() || ctx.h.network().epoch() != epoch {
                        return Ok(None);
                    }
                    let (state, pending) = ctx.schedule().await?;
                    if state != BtState::Paused {
                        if pending
                            || !matches!(
                                state,
                                BtState::Downloading | BtState::Seeding | BtState::Blocked
                            )
                        {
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
                live = session.live(ctx.explicit.as_ref()).map_err(Peer)?;
                peers.refresh(&mut live, bound, ctx.h.network().task_scoped());
                continue;
            }
            // 暂停与继续可能发生在两次轮询之间。仍未获准恢复时应退出旧会话，
            // 不能沿用先前的位图发起通告或继续轮询 Peer。
            if pending {
                return Ok(None);
            }
            // stopped 的回包可能晚于重新允许分享的命令。只替换已结束的会话，
            // 其它寻址版本仍保留各自的重询期限。
            if !live.retired.is_empty()
                && (state != BtState::Completed || !live.has_tracker() && peers.is_empty())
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
                    let wake=peers.fill(&ctx.config,&ctx.h);
                    // 首轮无有效候选或额度时放弃交接，不保留未获正文授权的连接。
                    peers.handoff.clear();
                    wake
                }
                // 已启动的站点按协议顺序通告 completed、stopped。停止期间不再发起新拨号。
                BtState::Completed if live.has_tracker() || !peers.is_empty() => {
                    ctx.publish(state);
                    None
                }
                BtState::Blocked if !peers.is_empty() => {
                    // 收紧名额只影响新准入。已有连接继续独立核对上下行权限。
                    ctx.publish(state);
                    None
                }
                _ => return Ok(None),
            };
            let wake=if ctx.h.network().task_scoped() && ctx.config.pex.is_some() && let Bound::Files(t)=bound {
                wake.into_iter().chain(t.announce_pex()).min()
            }else{wake};
            tokio::select! {
                r = changed.changed() => r.map_err(|e| Peer(e.into()))?,
                _ = async {if let Some(rx)=&mut pieces {let _=rx.changed().await;}}, if pieces.is_some() => peers.activate(),
                _ = defaults.changed(), if matches!(state, BtState::Resolving | BtState::Downloading) => {
                    // 重新检查下载权限后再消费最新快照。
                    defaults.mark_changed();
                }
                event = live.changed() => {
                    peers.refresh(&mut live, bound, ctx.h.network().task_scoped());
                    match event {
                        Ok(Report::Dht{responses,announced,..})=>crate::diagnostics::bt(ctx.id,"dht",false,format_args!("responses={responses} announced={announced}")),
                        Ok(_) | Err(Failure::Tracker(tracker::Failure::Closed) | Failure::Dht(dht::Failure::Closed)) => {}
                        Err(error) => ctx.error(error),
                    }
                }
                _ = async {if let Some(p)=&pool{p.failed.notified().await}},if pool.is_some()=>{
                    if let Some(p)=&pool{
                        if p.reset_failed(){
                            crate::diagnostics::bt(ctx.id,"metadata_verify_failed",true,format_args!("reset=true"));
                        }
                        peers.refresh(&mut live, bound, ctx.h.network().task_scoped());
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
        }.await;
        // 阶段切换前先归还所有旧连接及块凭证，暂停或退出由 Drop 兜底。
        if let Ok(Some(m)) = &mut outcome
            && !m.torrent().is_private()
            && (ctx.config.pex.is_none() || ctx.h.network().task_scoped())
        {
            peers.collect(m).await;
        }
        peers.shutdown().await;
        outcome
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
        let id = session.identity();
        tokio::task::spawn_blocking(move || Metadata::selected(bytes, id))
            .await
            .map_err(|_| Error::Closed)??
    };
    session.bind(verified, entries).await
}
