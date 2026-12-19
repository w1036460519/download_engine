//! ED2K Server 属于整个引擎。驱动登记与套接字准入分开，暂停或退避时不占连接名额。
use super::{Limits, Network, NetworkError, Result, State, address_ok, next_id};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{net::TcpStream, sync::watch};
use tokio_util::sync::CancellationToken;

pub(super) struct Link {
    pub address: SocketAddr,              // 用实际拨号地址计入单 IP 限制
    pub online: bool,                     // 收到有效 ID 后释放拨号额度
    pub(super) cancel: CancellationToken, // 缩容后实际退出前仍计入准入检查
}

pub(crate) struct ServerLease {
    net: Network,
    pub cancel: CancellationToken, // 撤销整个网络版本的授权
}

pub(crate) struct ServerAttempt<'a> {
    lease: &'a ServerLease,        // 连接先于驱动释放
    pub generation: u64,           // 每次重拨使用新编号
    pub cancel: CancellationToken, // 暂停只撤销本次拨号或已建立的连接
    pub timeout: Duration,         // 建连和登录共用截止时间
    pub retry: Duration,           // 故障退避基数
}

impl Network {
    pub(crate) fn server_lease(&self) -> Result<ServerLease> {
        let mut s = self.inner.lock().unwrap();
        s.limits()?;
        if !s.policy.p2p || s.policy.proxy.is_some() {
            return Err(NetworkError::Policy);
        }
        if s.server_owner.is_some() {
            return Err(NetworkError::Capacity);
        }
        let cancel = CancellationToken::new();
        s.server_owner = Some(cancel.clone());
        Ok(ServerLease {
            net: self.clone(),
            cancel,
        })
    }
}

impl State {
    pub(super) fn server_dialing(&self) -> usize {
        usize::from(self.server_link.as_ref().is_some_and(|l| !l.online))
    }

    pub(super) fn trim_server(&self, limits: Limits) {
        if let Some(link) = &self.server_link
            && !link.online
            && (self.total() > self.ordinary_capacity(limits)
                || self.attempts().filter(|p| p.address.is_some()).count() + 1 > limits.dialing
                || self.address_count(link.address.ip(), None) > limits.per_ip)
        {
            link.cancel.cancel();
        }
    }
}

impl ServerLease {
    pub fn changes(&self) -> watch::Receiver<()> {
        self.net.changes()
    }

    pub fn paused(&self) -> bool {
        self.net.inner.lock().unwrap().ed2k_paused
    }

    pub fn begin(&self, address: SocketAddr) -> Result<ServerAttempt<'_>> {
        let mut s = self.net.inner.lock().unwrap();
        let limits = s.limits()?;
        if self.cancel.is_cancelled() || s.ed2k_paused || !address_ok(address) {
            return Err(NetworkError::Stale);
        }
        s.sweep();
        if s.server_link.is_some() || s.total() >= s.ordinary_capacity(limits) {
            return Err(NetworkError::Capacity);
        }
        let generation = next_id()?;
        s.debit(address, None)?;
        let cancel = self.cancel.child_token();
        s.server_link = Some(Link {
            address,
            online: false,
            cancel: cancel.clone(),
        });
        Ok(ServerAttempt {
            lease: self,
            generation,
            cancel,
            timeout: limits.attempt_timeout.min(limits.timeout),
            retry: limits.retry,
        })
    }
}

impl ServerAttempt<'_> {
    pub fn connected(&self) -> Result<()> {
        let mut s = self.lease.net.inner.lock().unwrap();
        if self.cancel.is_cancelled() {
            return Err(NetworkError::Stale);
        }
        s.server_link.as_mut().ok_or(NetworkError::Stale)?.online = true;
        Ok(())
    }

    // 网络策略撤销与每次实际提交串行化。就绪等待、限速和用户回调均在锁外。
    pub fn try_write(&self, socket: &TcpStream, bytes: &[u8]) -> io::Result<usize> {
        let _state = self.lease.net.inner.lock().unwrap();
        if self.cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        socket.try_write(bytes)
    }
}

impl Drop for ServerAttempt<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.lease.net.inner.lock().unwrap().server_link = None;
        self.lease.net.changed.notify_one();
    }
}

impl Drop for ServerLease {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.net.inner.lock().unwrap().server_owner = None;
        self.net.changed.notify_one();
    }
}
