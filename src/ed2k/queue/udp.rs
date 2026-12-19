//! UDP 排位回复没有文件哈希或事务号。每次使用独立的短期套接字，只接收当前端点的答复。
use super::{Entry, INTERVAL, LIFETIME, QueuePosition, Task};
use crate::{
    Direction::{Download, Upload},
    controller::SourcePhase,
    ed2k::{Ed2kError, PeerPolicy, Result, wire::Cursor},
    network::{Discovery, DiscoveryKind, NetworkError},
};
use std::{
    io,
    net::{SocketAddr, SocketAddrV4},
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

/// 远端排队提示，不能作为删源、读取文件或授予传输权限的依据。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueReply {
    Rank(u16),   // 本轮报告的名次
    Full,        // 对方表示等待队列已满
    Unavailable, // 对方表示当前文件不可用
}

fn decode(bytes: &[u8], version: u8, parts: usize) -> Option<QueueReply> {
    match bytes {
        [0xc5, 0x93] => Some(QueueReply::Full),
        [0xc5, 0x92] => Some(QueueReply::Unavailable),
        [0xc5, 0x91, data @ ..] => {
            let mut c = Cursor(data);
            if version == 4 && c.0.len() != 2 {
                let n = usize::from(c.short().ok()?);
                if n != 0 && n != parts {
                    return None;
                }
                c.take(n.div_ceil(8)).ok()?;
            }
            let rank = c.short().ok()?;
            c.end().ok()?;
            Some(QueueReply::Rank(rank))
        }
        _ => None,
    }
}

struct Check {
    position: QueuePosition,  // 只有还在本任务队列的原条目可用
    remote: SocketAddrV4,     // 来自对应 TCP 握手的 UDP 端口
    version: u8,              // 仅接受已支持的重询布局
    grant: CancellationToken, // 来源撤销后立即停止
    allow: PeerPolicy,        // 等待控制令牌后仍须复核
}

impl Check {
    fn allowed(&self) -> bool {
        let SocketAddr::V4(tcp) = self.position.address else {
            return false;
        };
        !self.grant.is_cancelled() && (self.allow)(tcp) && (self.allow)(self.remote)
    }

    async fn run(&self, task: &Task, round: &Discovery) -> Result<QueueReply> {
        let mut data = vec![0xc5, 0x90];
        data.extend(task.file.hash);
        if self.version == 4 {
            // 客户端单向探测不公开本地可分享范围，全零位图和零片数含义不同。
            data.extend(task.status(false));
        }
        if self.version >= 3 {
            data.extend([0; 2]);
        }
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let budget = task.h.bandwidth();
        socket.writable().await?;
        let mut denied = None;
        let sent = budget
            .control_message(Upload, data.len(), &round.cancel, || {
                if !self.allowed() {
                    denied = Some(NetworkError::Policy);
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                if let Err(e) = round.dial(self.remote.into()) {
                    denied = Some(e);
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                let mut queues = task.queue().0.lock().unwrap();
                let entry = queues
                    .get_mut(&self.position.address)
                    .filter(|e| {
                        e.matches(self.position)
                            && e.epoch == round.epoch
                            && e.udp_due <= Instant::now()
                    })
                    .ok_or(io::ErrorKind::Interrupted)?;
                if round.cancel.is_cancelled() {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                socket.try_send_to(&data, self.remote.into())?;
                let now = Instant::now();
                entry.udp_due = now + INTERVAL;
                // 丢包时允许稍后回到 TCP，但不能用 UDP 超时制造紧密重询。
                entry.position.retry_at = now + Duration::from_secs(20);
                Ok(())
            })
            .await;
        if let Some(e) = denied {
            return Err(e.into());
        }
        sent?;
        let mut buffer = vec![0u8; task.file.status_count().div_ceil(8) + 7];
        loop {
            let (n, source) = socket.recv_from(&mut buffer).await?;
            budget
                .control_message(Download, n.max(1), &round.cancel, || Ok(()))
                .await?;
            if source != SocketAddr::V4(self.remote) || n == buffer.len() {
                continue;
            }
            let Some(reply) = decode(&buffer[..n], self.version, task.file.status_count()) else {
                continue;
            };
            if !self.allowed() {
                return Err(NetworkError::Policy.into());
            }
            let mut queues = task.queue().0.lock().unwrap();
            let e = queues
                .get_mut(&self.position.address)
                .filter(|e| {
                    e.source.is_none()
                        && e.epoch == round.epoch
                        && e.position.user_hash == self.position.user_hash
                        && e.position.udp == Some(self.remote)
                        && !e.grant.is_cancelled()
                })
                .ok_or(Ed2kError::Cancelled)?;
            e.position.retry_at = e.udp_due;
            e.position.rank = match reply {
                QueueReply::Rank(n) => Some(n.into()),
                _ => None,
            };
            return Ok(reply);
        }
    }
}

impl Entry {
    fn matches(&self, position: QueuePosition) -> bool {
        self.position == position
            && self.source.is_none()
            && !self.grant.is_cancelled()
            && self.position.retry_at + LIFETIME > Instant::now()
    }
}

impl Task {
    // UDP 超时后 TCP 可以先到期，此时不能再等下一轮 UDP。
    pub(crate) fn udp_ready(&self, position: QueuePosition) -> bool {
        self.queue()
            .0
            .lock()
            .unwrap()
            .get(&position.address)
            .is_some_and(|e| e.matches(position) && e.udp_due <= Instant::now())
    }

    /// 向已断开的队列来源重询一次。position 取自 queue_positions，allow 同时审核 TCP 和 UDP 端点。
    /// 到期前返回 RetryAt。响应只更新排名，不拨 TCP。超时或撤销后关闭本轮套接字，deadline 包含等待额度。
    pub async fn reask_udp(
        &self,
        position: QueuePosition,
        allow: PeerPolicy,
        deadline: Instant,
    ) -> Result<QueueReply> {
        if deadline <= Instant::now() {
            return Err(Ed2kError::Timeout);
        }
        let check = {
            let queues = self.queue().0.lock().unwrap();
            let e = queues
                .get(&position.address)
                .filter(|e| e.matches(position))
                .ok_or(NetworkError::Stale)?;
            let remote = position.udp.ok_or(Ed2kError::Capability)?;
            if e.udp_due > Instant::now() {
                return Err(NetworkError::RetryAt(e.udp_due).into());
            }
            Check {
                position,
                remote,
                version: e.version,
                grant: e.grant.clone(),
                allow,
            }
        };
        if !check.allowed() {
            return Err(NetworkError::Policy.into());
        }
        let round = timeout_at(
            deadline,
            self.h
                .discover_with(self.id, SourcePhase::Transfer, DiscoveryKind::Ed2kQueue),
        )
        .await
        .map_err(|_| Ed2kError::Timeout)??;
        let deadline = deadline
            .min(Instant::now() + round.limits.attempt_timeout.min(Duration::from_secs(10)));
        let stop = round.cancel.child_token();
        let _on_drop = stop.clone().drop_guard();
        let task = self.clone();
        // 独立驱动撤销与归还，调用方在等待暂停回执期间也能收回该轮资源。
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(Ed2kError::Cancelled),
                _ = check.grant.cancelled() => Err(Ed2kError::Cancelled),
                result = timeout_at(deadline, check.run(&task, &round)) => {
                    result.map_err(|_| Ed2kError::Timeout)?
                }
            }
        })
        .await
        .map_err(|_| Ed2kError::Cancelled)?
    }
}
