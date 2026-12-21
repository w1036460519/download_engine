//! Kad2 共享端口独立于 Server。暂停撤销这一代所有收发，网络换代还须释放端口。
use super::{Network, NetworkError, Result, State, address_ok};
use std::{collections::HashSet, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
mod tasks;

pub(super) struct Port {
    pub probe: Option<SocketAddr>, // 请求独立 UDP 入站验证使用的短 TCP 连接
    files: tasks::Files,
    close: CancellationToken,         // 网络授权失效或最后一个句柄退出
    active: CancellationToken,        // 暂停后永不复用这一代
    listening: bool,                  // 绑定完成后由独立监听任务持有
    rounds: usize,                    // 包含等待控制令牌和拨号的查找与回复
    pub pending: HashSet<SocketAddr>, // Kad 无通用事务号，同一端点只允许一个在途请求
}

pub(crate) struct KadLease {
    net: Network,
    pub close: CancellationToken,
    pub done: CancellationToken, // 套接字和最后一轮网络授权均已释放
}

pub(crate) struct KadRound {
    pub epoch: u64,                      // TCP 入站成功只回写到发起探测时的网络
    task: Option<(crate::TaskId, bool)>, // 查源与发布独立撤销
    pub sources: usize,                  // 单轮来源上限
    lease: Arc<KadLease>,                // 释放本轮之前不允许替换端口
    pub cancel: CancellationToken,       // 只读授权，调用方不得主动取消
    pub timeout: Duration,               // 实际发送后的单次应答时限
}

// 仅在数据报成功交给系统后持有。取消、超时、丢弃 future 都归还同一名额。
pub(crate) struct KadPermit<'a> {
    lease: &'a KadLease,
    address: SocketAddr,
}

impl Network {
    pub(crate) fn kad_lease(&self) -> Result<KadLease> {
        let mut s = self.inner.lock().unwrap();
        let l = s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() || s.ed2k_paused {
            return Err(NetworkError::Policy);
        }
        s.sweep();
        if s.kad.is_some() || s.total() >= s.ordinary_capacity(l) {
            return Err(NetworkError::Capacity);
        }
        let close = CancellationToken::new();
        s.kad = Some(Port {
            probe: None,
            files: tasks::Files::default(),
            active: close.child_token(),
            close: close.clone(),
            listening: false,
            rounds: 0,
            pending: HashSet::new(),
        });
        Ok(KadLease {
            net: self.clone(),
            close,
            done: CancellationToken::new(),
        })
    }

    pub(crate) fn pause_ed2k(&self, paused: bool) {
        let mut s = self.inner.lock().unwrap();
        if paused {
            s.stop_ed2k();
        } else if s.ed2k_paused {
            s.ed2k_paused = false;
            if let Some(port) = &mut s.kad {
                port.active = port.close.child_token();
            }
        }
    }
}

impl State {
    pub(super) fn kad_dialing(&self) -> usize {
        usize::from(self.kad.as_ref().is_some_and(|p| p.probe.is_some()))
    }

    pub(super) fn kad_queries(&self) -> usize {
        self.kad.as_ref().map_or(0, |port| port.pending.len())
    }

    pub(super) fn revoke_ed2k(&self) {
        if let Some(owner) = &self.server_owner {
            owner.cancel();
        }
        if let Some(port) = &self.kad {
            port.close.cancel();
        }
    }

    // 暂停回执等待所有收发退出，包括未取得令牌的等待者。引擎退出还等待实际绑定的套接字关闭。
    pub(super) fn stop_ed2k(&mut self) -> bool {
        if !self.ed2k_paused {
            self.revoke_handshakes(crate::Protocol::Ed2k);
            self.ed2k_paused = true;
        }
        if let Some(link) = &self.server_link {
            link.cancel.cancel();
        }
        if let Some(port) = &self.kad {
            port.active.cancel();
        }
        self.server_link.is_some()
            || self
                .kad
                .as_ref()
                .is_some_and(|p| p.rounds != 0 || (self.closed && p.listening))
    }
}

impl KadLease {
    pub fn activate(self) -> Result<Arc<Self>> {
        {
            let mut s = self.net.inner.lock().unwrap();
            s.limits()?;
            if s.ed2k_paused || self.close.is_cancelled() {
                return Err(NetworkError::Policy);
            }
            s.kad.as_mut().ok_or(NetworkError::Stale)?.listening = true;
        }
        Ok(Arc::new(self))
    }

    pub fn round(self: &Arc<Self>) -> Result<KadRound> {
        let mut s = self.net.inner.lock().unwrap();
        let l = s.limits()?;
        if s.ed2k_paused || self.close.is_cancelled() {
            return Err(NetworkError::Policy);
        }
        let epoch = s.epoch;
        let port = s.kad.as_mut().ok_or(NetworkError::Stale)?;
        port.rounds += 1;
        Ok(KadRound {
            epoch,
            lease: self.clone(),
            task: None,
            sources: l.sources,
            cancel: port.active.clone(),
            timeout: l.attempt_timeout.min(l.timeout).min(Duration::from_secs(5)),
        })
    }

    // 回调已在路径规划时占用拨号额度。写入需与任务、网络和具体尝试的撤销串行。
    pub(crate) fn send_callback(
        &self,
        id: super::AttemptId,
        grant: &CancellationToken,
        socket: &UdpSocket,
        target: SocketAddr,
        bytes: &[u8],
    ) -> io::Result<()> {
        let state = self.net.inner.lock().unwrap();
        if self.close.is_cancelled()
            || state.ed2k_paused
            || grant.is_cancelled()
            || !state.pending.get(&id).is_some_and(|p| {
                p.callback_wait
                    && matches!(p.path, super::Path::UdpCallback | super::Path::Buddy)
                    && p.address == Some(target)
                    && p.deadline > tokio::time::Instant::now()
                    && !p.cancel.is_cancelled()
            })
        {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if socket.try_send_to(bytes, target)? != bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        Ok(())
    }

    // 只在共享控制预算批准后执行，系统拒收时回滚拨号计数。回复不占主动查询额度。
    pub fn send(
        &self,
        round: &KadRound,
        socket: &UdpSocket,
        addr: SocketAddr,
        bytes: &[u8],
        query: bool,
    ) -> io::Result<Option<KadPermit<'_>>> {
        let mut s = self.net.inner.lock().unwrap();
        if s.ed2k_paused
            || self.close.is_cancelled()
            || round.cancel.is_cancelled()
            || !address_ok(addr)
        {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if query {
            s.sweep();
            if s.kad.as_ref().is_none_or(|p| p.pending.contains(&addr))
                || s.debit(addr, None).is_err()
            {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        if let Err(e) = socket.try_send_to(bytes, addr) {
            if query {
                s.dials.pop_back();
            }
            return Err(e);
        }
        if query {
            s.kad.as_mut().unwrap().pending.insert(addr);
            Ok(Some(KadPermit {
                lease: self,
                address: addr,
            }))
        } else {
            Ok(None)
        }
    }
}

impl Drop for KadRound {
    fn drop(&mut self) {
        let mut s = self.lease.net.inner.lock().unwrap();
        if let Some(port) = &mut s.kad {
            port.rounds -= 1;
            if let Some((id, publish)) = self.task {
                port.files.finish(id, publish);
            }
            if (port.rounds == 0 || self.task.is_some()) && self.cancel.is_cancelled() {
                self.lease.net.changed.notify_one();
            }
        }
    }
}

impl Drop for KadPermit<'_> {
    fn drop(&mut self) {
        if let Some(port) = &mut self.lease.net.inner.lock().unwrap().kad {
            port.pending.remove(&self.address);
        }
        self.lease.net.changed.notify_one();
    }
}

impl Drop for KadLease {
    fn drop(&mut self) {
        self.close.cancel();
        self.net.inner.lock().unwrap().kad = None;
        self.net.changed.notify_one();
        self.done.cancel();
    }
}

// 探测连接没有任务和文件权限。TCP 握手与请求写完即释放，等 UDP 结果时不占物理连接。
pub(crate) struct ProbeDial<'a>(&'a KadLease);

impl KadRound {
    pub fn probe_dial(&self, address: SocketAddr) -> Result<ProbeDial<'_>> {
        let mut state = self.lease.net.inner.lock().unwrap();
        let l = state.limits()?;
        if self.cancel.is_cancelled() || !address_ok(address) {
            return Err(NetworkError::Policy);
        }
        state.sweep();
        if state.kad_dialing() != 0 || state.total() >= state.ordinary_capacity(l) {
            return Err(NetworkError::Capacity);
        }
        state.debit(address, None)?;
        state.kad.as_mut().unwrap().probe = Some(address);
        Ok(ProbeDial(&self.lease))
    }
}

impl Drop for ProbeDial<'_> {
    fn drop(&mut self) {
        if let Some(port) = &mut self.0.net.inner.lock().unwrap().kad {
            port.probe = None;
        }
        self.0.net.changed.notify_one();
    }
}
