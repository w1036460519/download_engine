//! 路径选择和尝试仲裁。发放拨号许可后才调用驱动，失败回执只更新当前路径。
use super::*;
use pool::{Connection, Pending};
use tokio::time::timeout_at;

enum Mode {
    Shared,
    Exclusive(Option<Duration>),
    CallbackAttempt,
}

// 原生回调等待对端主动连接。放弃等待与普通拨号共用 Attempt 的回收逻辑。
pub(crate) struct CallbackAttempt(Box<Attempt>);

impl CallbackAttempt {
    pub(crate) fn id(&self) -> AttemptId {
        self.0.id
    }
    pub(crate) fn deadline(&self) -> Instant {
        self.0.deadline
    }
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.0.cancel.child_token()
    }

    pub(crate) fn fail(&self, cause: Failure) {
        let a = &self.0;
        a.net
            .inner
            .lock()
            .unwrap()
            .failed(a.id, a.route, NetworkError::Failed(cause));
    }
}

enum Step {
    Ready(ConnectionId),
    Waiting(CancellationToken),
    Start(Box<Attempt>),
}

struct Attempt {
    net: Network,
    id: AttemptId,
    first: u64,
    epoch: u64,
    route: Option<Route>,
    offer: Option<Offer>,
    deadline: Instant,
    done: CancellationToken,
    cancel: CancellationToken,
    finished: bool,
}

impl ChannelLease {
    pub(crate) fn reserve_callback(&self, until: Instant) -> Result<CallbackAttempt> {
        let step = {
            let mut s = self.slot.net.inner.lock().unwrap();
            let deadline = until.min(Instant::now() + s.limits()?.timeout);
            s.plan(
                self,
                false,
                Mode::CallbackAttempt,
                deadline,
                &HashSet::new(),
            )?
        };
        match step {
            Step::Start(a) => Ok(CallbackAttempt(a)),
            _ => Err(NetworkError::Stale),
        }
    }

    /// 复用已有连接或等待同上下文的在途尝试。调用方必须持有通道直到流退出。
    /// provider 为 None 时不会发起新协商。连接额度不足立即返回，不在内核中忙等。
    pub async fn connect(
        &self,
        transport: Arc<dyn Transport>,
        provider: Option<Arc<dyn RendezvousProvider>>,
    ) -> Result<ConnectionId> {
        self.connect_with_budget(transport, provider, None).await
    }
    // 仅由内部独占协议传入建连及握手总预算，不扩大调用方或来源授权期限。
    pub(super) async fn connect_with_budget(
        &self,
        transport: Arc<dyn Transport>,
        provider: Option<Arc<dyn RendezvousProvider>>,
        budget: Option<Duration>,
    ) -> Result<ConnectionId> {
        let net = &self.slot.net;
        let exclusive = transport.exclusive();
        let timeout = net.inner.lock().unwrap().limits()?.timeout;
        let deadline = Instant::now() + timeout;
        let mut tried = HashSet::new();
        loop {
            if self.is_cancelled() {
                return Err(NetworkError::Stale);
            }
            let step = net.inner.lock().unwrap().plan(
                self,
                provider.is_some(),
                if exclusive {
                    Mode::Exclusive(budget)
                } else {
                    Mode::Shared
                },
                deadline,
                &tried,
            )?;
            let done = match step {
                Step::Ready(id) => return Ok(id),
                Step::Waiting(done) => done,
                Step::Start(attempt) => {
                    if let Some(r) = attempt.route {
                        tried.insert(r);
                    }
                    let done = attempt.done.clone();
                    let transport = transport.clone();
                    let provider = provider.clone();
                    // 驱动由连接池持有，最先申请的流退出不影响其他合法使用者。
                    tokio::spawn(async move {
                        attempt.run(transport, provider).await;
                    });
                    done
                }
            };
            tokio::select! {
                biased;
                _=self.cancelled()=>return Err(NetworkError::Stale),
                _=done.cancelled()=>{},
                _=tokio::time::sleep_until(deadline)=>return Err(NetworkError::Failed(Failure::Timeout)),
            }
        }
    }
}

impl State {
    fn compatible(&self, src: Source, other: Source, path: Path) -> bool {
        if path == Path::Assisted {
            return src == other;
        }
        if src == other {
            return true;
        }
        let (Some(a), Some(b)) = (self.sources.get(&src), self.sources.get(&other)) else {
            return false;
        };
        src.peer == other.peer
            && a.spec.endpoint == b.spec.endpoint
            && a.spec.scope == b.spec.scope
            && a.spec.private == b.spec.private
    }

    fn plan(
        &mut self,
        channel: &ChannelLease,
        assist: bool,
        mode: Mode,
        deadline: Instant,
        tried: &HashSet<Route>,
    ) -> Result<Step> {
        let exclusive = !matches!(mode, Mode::Shared);
        let callback_wait = matches!(mode, Mode::CallbackAttempt);
        self.sweep();
        let limits = self.limits()?;
        let src = channel.slot.source;
        let id = channel.slot.id;
        let user = self.streams.get_mut(&id).ok_or(NetworkError::Stale)?;
        if channel.is_cancelled() || user.cancel.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        if let Some(c) = user.connection {
            return Ok(Step::Ready(c));
        }
        if let Some(e) = user.error.take() {
            return Err(e);
        }
        let fallback = user.fallback;
        if let Some(a) = user.attempt
            && let Some(p) = self.pending.get(&a)
        {
            return Ok(Step::Waiting(p.done.clone()));
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(NetworkError::Failed(Failure::Timeout));
        }
        let binding = self.sources.get(&src).ok_or(NetworkError::Stale)?;
        binding.eligible()?;
        let spec = &binding.spec;
        let can_assist = self.policy.assistance
            && self.policy.proxy.is_none()
            && !self.disabled.contains(&src.task)
            && !spec.private
            && src.protocol != Protocol::Http;
        let reusable = self
            .live
            .iter()
            .filter(|(key, c)| {
                !exclusive
                    && c.pause.is_none()
                    && (c.path != Path::Assisted || can_assist)
                    && self.compatible(src, c.source, c.path)
                    && self
                        .streams
                        .values()
                        .filter(|u| !u.cancel.is_cancelled() && u.connection == Some(**key))
                        .count()
                        < c.capacity.min(limits.streams_per_connection)
            })
            .map(|(key, _)| *key)
            .min_by_key(|key| key.0);
        if let Some(key) = reusable {
            self.check_task(src.task, None, Some(key), src.protocol == Protocol::Bt)?;
            self.streams
                .get_mut(&id)
                .ok_or(NetworkError::Stale)?
                .connection = Some(key);
            self.activity.task(src.task);
            return Ok(Step::Ready(key));
        }
        if let Some((&key, p)) = self.pending.iter().find(|(_, p)| {
            !exclusive
                && !p.exclusive
                && (p.path != Path::Assisted || can_assist)
                && self.compatible(src, p.source, p.path)
        }) {
            self.check_task(src.task, Some(key), None, src.protocol == Protocol::Bt)?;
            self.streams
                .get_mut(&id)
                .ok_or(NetworkError::Stale)?
                .attempt = Some(key);
            return Ok(Step::Waiting(p.done.clone()));
        }
        self.check_task(src.task, None, None, src.protocol == Protocol::Bt)?;
        let mut retry = None;
        let route = spec.routes.iter().copied().find(|r| {
            if self.policy.proxy.is_some() && r.path != Path::Tcp {
                return false;
            }
            if let Some(&until) = binding.cooldowns.get(r)
                && until > now
            {
                retry = Some(retry.map_or(until, |t: Instant| t.min(until)));
                return false;
            }
            !tried.contains(r)
        });
        let grant = spec.invitation.as_ref().filter(|i| {
            assist
                && can_assist
                && (fallback || spec.routes.is_empty())
                && !self.spent.contains_key(&i.ticket)
                && i.expires > now
        });
        let path = match route {
            Some(r) => r.path,
            None if grant.is_some() => Path::Assisted,
            None => {
                if fallback && let Some((_, reason)) = binding.stats.last_failure {
                    return Err(NetworkError::Failed(reason));
                }
                return Err(retry.map_or(NetworkError::Policy, NetworkError::RetryAt));
            }
        };
        if callback_wait {
            let context = match (&spec.endpoint, path) {
                (
                    Endpoint::Ed2k {
                        verified: None,
                        server: Some(server),
                    },
                    Path::ServerCallback,
                ) => route.is_some_and(|r| r.address == *server),
                (
                    Endpoint::Ed2k {
                        verified: None,
                        server: None,
                    },
                    Path::UdpCallback | Path::Buddy,
                ) => true,
                _ => false,
            };
            if !context || channel.direction != Direction::Download {
                return Err(NetworkError::Policy);
            }
            if self.inbound_count() >= limits.inbound {
                return Err(NetworkError::Capacity);
            }
        }
        let capacity = if path.callback() {
            limits.connections
        } else {
            self.ordinary_capacity(limits)
        };
        if let Endpoint::Http { authority, .. } = &spec.endpoint {
            let sites = self
                .pending
                .values()
                .map(|p| p.source)
                .chain(self.live.values().map(|c| c.source));
            let same_origin = |src: &Source| {
                self.sources.get(src).is_some_and(
                    |b| matches!(&b.spec.endpoint,Endpoint::Http{authority:a,..} if authority==a),
                )
            };
            if sites.filter(same_origin).count() >= limits.per_origin {
                return Err(NetworkError::Capacity);
            }
        }
        let attempt = match mode {
            Mode::Exclusive(Some(limit))
                if src.protocol == Protocol::Bt && self.quotas.is_some() =>
            {
                limit
            }
            _ => limits.attempt_timeout,
        };
        let deadline = deadline.min(now + attempt).min(spec.expires);
        let grant = grant.cloned();
        if self.total() >= capacity {
            let ip = route
                .map(|r| self.policy.proxy.map_or(r.address, |p| p.address).ip())
                .filter(|&ip| self.address_count(ip, None) >= limits.per_ip);
            self.release_paused(capacity, ip, None);
            if self.total() >= capacity {
                return Err(NetworkError::Capacity);
            }
        }
        let attempt = AttemptId(next_id()?);
        let connection = ConnectionId(next_id()?);
        let cancel = CancellationToken::new();
        let done = CancellationToken::new();
        let mut offer = None;
        let address = if let Some(r) = route {
            let addr = self.policy.proxy.map_or(r.address, |p| p.address);
            if callback_wait && path == Path::ServerCallback {
                // 复用现有 Server 会话，Peer 的实际 IP 在 inbound 时才可知。
                self.debit_dial()?;
            } else {
                self.debit_task(src.task, addr, None)?;
            }
            Some(addr)
        } else {
            let hint = grant.ok_or(NetworkError::Policy)?;
            if self.attempts().filter(|p| p.address.is_none()).count() >= limits.negotiations
                || self.spent.len() >= limits.tickets
                || self.probes() >= limits.probes
                || self
                    .pending
                    .values()
                    .any(|p| p.source.peer == src.peer && p.path == Path::Assisted)
            {
                return Err(NetworkError::Capacity);
            }
            offer = Some(Offer {
                attempt,
                protocol: src.protocol,
                epoch: self.epoch,
                deadline: deadline.min(hint.expires),
                invitation: hint,
                cancel: cancel.child_token(),
            });
            None
        };
        let deadline = offer.as_ref().map_or(deadline, |o| o.deadline);
        let binding = self.sources.get_mut(&src).ok_or(NetworkError::Stale)?;
        binding.stats.attempts = binding.stats.attempts.saturating_add(1);
        if let Some(offer) = &offer {
            self.spent
                .insert(offer.invitation.ticket, offer.invitation.expires);
        }
        self.streams
            .get_mut(&id)
            .ok_or(NetworkError::Stale)?
            .attempt = Some(attempt);
        self.pending.insert(
            attempt,
            Pending {
                exclusive,
                callback_wait,
                source: src,
                direction: channel.direction,
                connection,
                path,
                address,
                started: now,
                deadline,
                cancel: cancel.clone(),
                done: done.clone(),
            },
        );
        Ok(Step::Start(Box::new(Attempt {
            net: channel.slot.net.clone(),
            id: attempt,
            first: id,
            epoch: self.epoch,
            route,
            offer,
            deadline,
            done,
            cancel,
            finished: false,
        })))
    }

    fn failed(&mut self, id: AttemptId, route: Option<Route>, error: NetworkError) {
        let Some(p) = self.pending.remove(&id) else {
            return;
        };
        p.cancel.cancel();
        p.done.cancel();
        let retry = matches!(error,NetworkError::Failed(f) if f.retryable()) && route.is_some();
        if let Some(b) = self.sources.get_mut(&p.source) {
            b.stats.elapsed = p.started.elapsed();
            if let NetworkError::Failed(f) = error {
                b.stats.last_failure = Some((p.path, f));
                if retry
                    && let Some(route) = route
                    && let Some(l) = self.limits
                {
                    b.fail(route, l.retry);
                }
            }
        }
        for u in self.streams.values_mut().filter(|u| u.attempt == Some(id)) {
            u.attempt = None;
            u.fallback = retry;
            if !retry {
                u.error = Some(error);
            }
        }
        self.reap();
    }
}

impl Attempt {
    async fn prepare(&self, provider: Option<Arc<dyn RendezvousProvider>>) -> Result<Dial> {
        let (route, node) = if let Some(o) = &self.offer {
            let provider = provider.ok_or(NetworkError::Policy)?;
            let plan = provider.negotiate(o.clone()).await;
            // 协商结束即释放信令。数据连接由独立的取消令牌管理。
            o.cancel.cancel();
            let plan = plan.map_err(NetworkError::Failed)?;
            if plan.attempt != self.id
                || plan.epoch != self.epoch
                || plan.node != o.invitation.node
                || !assisted_address_ok(plan.address)
            {
                return Err(NetworkError::Failed(Failure::Credentials));
            }
            (
                Route {
                    path: Path::Assisted,
                    address: plan.address,
                },
                Some(plan.node),
            )
        } else {
            (self.route.ok_or(NetworkError::Stale)?, None)
        };
        let mut s = self.net.inner.lock().unwrap();
        s.sweep();
        if !s.pending.contains_key(&self.id)
            || s.epoch != self.epoch
            || Instant::now() >= self.deadline
        {
            return Err(NetworkError::Stale);
        }
        if node.is_some() {
            if s.probes() >= s.limits()?.probes {
                return Err(NetworkError::Capacity);
            }
            let task = s.pending[&self.id].source.task;
            s.debit_task(task, route.address, Some(self.id))?;
            s.pending
                .get_mut(&self.id)
                .ok_or(NetworkError::Stale)?
                .address = Some(route.address);
        }
        let pending = s.pending.get(&self.id).ok_or(NetworkError::Stale)?;
        let endpoint = s
            .sources
            .get(&pending.source)
            .ok_or(NetworkError::Stale)?
            .spec
            .endpoint
            .clone();
        Ok(Dial {
            attempt: self.id,
            connection: pending.connection,
            epoch: self.epoch,
            endpoint,
            route,
            proxy: s.policy.proxy,
            node,
            deadline: self.deadline,
            cancel: self.cancel.child_token(),
        })
    }

    async fn run(
        mut self,
        transport: Arc<dyn Transport>,
        provider: Option<Arc<dyn RendezvousProvider>>,
    ) {
        let result = {
            let work = async {
                let plan = self.prepare(provider).await?;
                let proof = transport
                    .connect(plan.clone())
                    .await
                    .map_err(NetworkError::Failed)?;
                if proof.endpoint != plan.endpoint || proof.node != plan.node {
                    return Err(NetworkError::Failed(Failure::Credentials));
                }
                Ok((plan, proof))
            };
            tokio::select! {
                biased;
                _=self.cancel.cancelled()=>Err(NetworkError::Stale),
                r=timeout_at(self.deadline,work)=>r.unwrap_or(Err(NetworkError::Failed(Failure::Timeout))),
            }
        };
        let mut s = self.net.inner.lock().unwrap();
        self.finished = true;
        if s.epoch != self.epoch || !s.pending.contains_key(&self.id) {
            s.stale = s.stale.saturating_add(1);
            s.draining.remove(&self.id);
            self.net.changed.notify_one();
            return;
        }
        let result = if Instant::now() >= self.deadline {
            Err(NetworkError::Failed(Failure::Timeout))
        } else {
            result
        };
        match result {
            Err(e) => s.failed(self.id, self.route, e),
            Ok((plan, proof)) => {
                let Some(pending) = s.pending.get(&self.id) else {
                    return;
                };
                let source = pending.source;
                let elapsed = pending.started.elapsed();
                let addr = plan.proxy.map_or(plan.route.address, |p| p.address);
                let connection = Connection {
                    bt: None,
                    pause: None,
                    source,
                    address: addr,
                    path: plan.route.path,
                    incoming: false,
                    capacity: if pending.exclusive {
                        1
                    } else {
                        proof.streams.get()
                    },
                    cancel: self.cancel.clone(),
                };
                if let Some(b) = s.sources.get_mut(&source) {
                    b.stats.elapsed = elapsed;
                    b.cooldowns.remove(&plan.route);
                }
                s.publish(plan.connection, connection, Some(self.id), self.first);
            }
        }
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if !self.finished {
            let mut s = self.net.inner.lock().unwrap();
            s.failed(self.id, self.route, NetworkError::Stale);
            s.draining.remove(&self.id);
            self.net.changed.notify_one();
        }
    }
}
