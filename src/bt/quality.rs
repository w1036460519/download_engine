//! 引擎内存中的累计计数。只按固定阶段和角色归类，不保留地址、任务列表或历史事件。
mod request;
#[cfg(test)]
mod tests;
use super::{BtError, Result, discovery::Activity};
use crate::{
    Error,
    network::{Failure, NetworkError},
};
pub(super) use request::{Dispatch, Request};
use std::sync::{Arc, Mutex, atomic::Ordering};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Path {
    Direct,
    Initiator,
    Target,
}

/// 一次逻辑连接可能在握手前被本地准入拒绝。外层取消不进入失败分布。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Failures {
    pub refused: u64,
    pub unreachable: u64,
    pub timeout: u64,
    pub identity: u64,
    pub protocol: u64,
    pub policy: u64,
    pub capacity: u64,
    pub other: u64,
}

fn cancelled(e: BtError) -> bool {
    use Error::{Closed, Completed, Deleting, Draining, Paused, SharingStopped, Stale};
    matches!(
        e,
        BtError::Cancelled
            | BtError::Network(NetworkError::Stale | NetworkError::Failed(Failure::Revoked))
            | BtError::Network(NetworkError::Control(
                Closed | Completed | Deleting | Draining | Paused | SharingStopped | Stale
            ))
            | BtError::Kernel(
                Closed | Completed | Deleting | Draining | Paused | SharingStopped | Stale
            )
    )
}

impl Failures {
    fn record(&mut self, error: BtError) {
        use BtError::Network;
        use NetworkError::Failed;
        let count = match error {
            Network(Failed(Failure::Refused)) => &mut self.refused,
            Network(Failed(Failure::Unreachable)) => &mut self.unreachable,
            Network(Failed(Failure::Timeout))
            | BtError::Timeout
            | BtError::Io(std::io::ErrorKind::TimedOut) => &mut self.timeout,
            Network(Failed(Failure::Content)) | BtError::Handshake | BtError::Identity => {
                &mut self.identity
            }
            BtError::Wire
            | BtError::HandshakeInterrupted
            | BtError::Encryption
            | BtError::Proof
            | BtError::Integrity(_)
            | BtError::HashConflict(_)
            | BtError::MetadataRejected
            | Network(Failed(Failure::Credentials)) => &mut self.protocol,
            Network(NetworkError::Policy) | BtError::Kernel(Error::Blocked) => &mut self.policy,
            Network(
                NetworkError::Capacity | NetworkError::RetryAt(_) | Failed(Failure::Throttled),
            )
            | BtError::Kernel(Error::Busy) => &mut self.capacity,
            _ => &mut self.other,
        };
        *count += 1;
    }
}

/// 一次调度选择一种路径。加密协商回退和 SYN 重传不增加路径尝试数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PathStats {
    pub attempts: u64,
    pub pending: u64, // 正在准入、建连或握手
    pub cancelled: u64,
    pub settled: u64, // 已核验身份或失败，排除取消
    pub connected: u64,
    pub failures: Failures,
    pub syn_sent: u64,    // 仅协调路径，首次 SYN 已提交给 UDP 套接字
    pub syn_settled: u64, // 已发 SYN 且建连结果已结算
    pub observing: u64,   // 有下载需求，尚未收到首个已验证分片
    pub download_cancelled: u64,
    pub download_settled: u64,
    pub delivered: u64, // 每条连接最多一次
}

/// A 在等待 B 回应的阶段。匹配 CONNECT 后的实际连接结果单列在 initiator。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Requests {
    pub considered: u64, // 直连路径失败，进入协调条件检查
    pub queued: u64,
    pub pending: u64,
    pub sent: u64,
    pub accepted: u64,
    pub rejected: u64,
    pub timed_out: u64, // 完整写出后等不到匹配应答
    pub unsent: u64,    // 控制帧排队到期
    pub cancelled: u64,
    pub download_missed: u64, // 有下载需求时被拒绝或无应答
}

/// B 的两端通知分别写完才计入各自的写出量。B 无法断言 A 和 C 已经互连。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Relay {
    pub queued: u64, // 已同时取得两个队列位置的会合数
    pub rejected: u64,
    pub missing_endpoint: u64,
    pub connect_frames_sent: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Metadata {
    pub attempts: u64,
    pub pending: u64,
    pub cancelled: u64,
    pub verified: u64,
    pub failures: Failures,
}

/// 分母为零表示尚无可评估样本。客户端按两个快照的分子、分母差值计算区间比例。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Sample {
    pub successes: u64,
    pub settled: u64,
}

/// 只统计本机作为发起方的协调路径。重发包和作为受邀方的连接不会加入分母。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Rates {
    pub response: Sample,
    pub connection: Sample,
    pub punch: Sample,
    pub download: Sample,
}

impl Rates {
    fn from_counts(r: Requests, p: PathStats) -> Self {
        let missed = r.rejected + r.timed_out;
        Self {
            response: Sample {
                successes: r.accepted,
                settled: r.accepted + missed,
            },
            connection: Sample {
                successes: p.connected,
                settled: p.settled + missed,
            },
            punch: Sample {
                successes: p.connected,
                settled: p.syn_settled,
            },
            download: Sample {
                successes: p.delivered,
                settled: p.download_settled + r.download_missed,
            },
        }
    }
}

/// 同一运行内的快照按 sequence 递增。重复读取不会重复计入业务事件。
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Snapshot {
    pub version: u8,
    pub run: Option<String>, // 每次启动重新生成，仅用于区分计数清零
    pub sequence: u64,
    pub elapsed_ms: u64,
    pub rates: Rates,
    pub metadata: Metadata,
    pub pex_added: u64, // 通过地址和容量检查后首次出现在当前引荐表
    pub direct: PathStats,
    pub requests: Requests,
    pub initiator: PathStats,
    pub relay: Relay,
    pub invitations: u64, // C 接纳的一次性邀请，实际进入拨号的次数见 target.attempts
    pub target: PathStats,
}

impl Snapshot {
    fn path(&mut self, path: Path) -> &mut PathStats {
        match path {
            Path::Direct => &mut self.direct,
            Path::Initiator => &mut self.initiator,
            Path::Target => &mut self.target,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Counters {
    start: Instant,
    inner: Arc<Mutex<Snapshot>>,
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            inner: Arc::new(Mutex::new(Snapshot {
                version: 1,
                run: getrandom::u64().ok().map(|id| format!("{id:016x}")),
                ..Default::default()
            })),
        }
    }
}

impl Counters {
    pub(crate) fn snapshot(&self) -> Box<Snapshot> {
        let mut state = self.inner.lock().unwrap();
        state.elapsed_ms = self.start.elapsed().as_millis() as u64;
        state.sequence = state.sequence.saturating_add(1);
        state.rates = Rates::from_counts(state.requests, state.initiator);
        Box::new(state.clone())
    }

    // 仅在事件边界短暂持锁，不跨 await，不调用外部代码。
    pub(super) fn record(&self, update: impl FnOnce(&mut Snapshot)) {
        update(&mut self.inner.lock().unwrap());
    }

    pub(super) fn syn(&self, activity: &Activity) {
        if let Some(&path) = activity.route.get()
            && !activity.syn_sent.swap(true, Ordering::Relaxed)
        {
            self.record(|s| s.path(path).syn_sent += 1);
        }
    }

    pub(super) fn connected(&self, activity: &Activity) {
        activity.connected.store(true, Ordering::Relaxed);
        self.record(|s| {
            let p = s.path(activity.path());
            p.pending -= 1;
            p.settled += 1;
            p.connected += 1;
            p.syn_settled += u64::from(activity.syn_sent.load(Ordering::Relaxed));
        });
    }

    pub(super) fn delivered(&self, activity: &Activity) {
        if activity.downloading.load(Ordering::Relaxed) {
            self.record(|s| {
                let p = s.path(activity.path());
                p.observing -= 1;
                p.delivered += 1;
                p.download_settled += 1;
            });
        }
    }

    /// 一条候选可以先直连再协调。前一次尝试返回后先完成结算，再切换角色。
    pub(super) fn observe<'a>(
        &'a self,
        activity: Option<&'a Activity>,
        downloading: bool,
    ) -> Attempt<'a> {
        if let Some(activity) = activity {
            activity.downloading.store(downloading, Ordering::Relaxed);
            self.record(|s| {
                let p = s.path(activity.path());
                p.attempts += 1;
                p.pending += 1;
                p.observing += u64::from(downloading);
            });
        }
        Attempt {
            counters: self,
            activity,
            result: None,
        }
    }

    pub(super) fn metadata(&self) -> Fetch<'_> {
        self.record(|s| {
            s.metadata.attempts += 1;
            s.metadata.pending += 1;
        });
        Fetch(self, None)
    }
}

// 异步任务可能在任意阶段被移除。唯一的持有者负责结算，不依赖日志或连接表轮询。
pub(super) struct Attempt<'a> {
    counters: &'a Counters,
    activity: Option<&'a Activity>,
    result: Option<Result<()>>,
}

impl Attempt<'_> {
    pub(super) fn finish(mut self, result: Result<()>) -> Result<()> {
        self.result = Some(result);
        result
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let Some(activity) = self.activity else {
            return;
        };
        let connected = activity.connected.load(Ordering::Relaxed);
        let observing = activity.downloading.load(Ordering::Relaxed)
            && !activity.verified.load(Ordering::Relaxed);
        if connected && !observing {
            return;
        }
        let interrupted = self.result.is_none_or(|r| r.is_err_and(cancelled));
        self.counters.record(|s| {
            let p = s.path(activity.path());
            if !connected {
                p.pending -= 1;
                if interrupted {
                    p.cancelled += 1;
                } else {
                    p.settled += 1;
                    p.syn_settled += u64::from(activity.syn_sent.load(Ordering::Relaxed));
                    if let Some(Err(error)) = self.result {
                        p.failures.record(error);
                    }
                }
            }
            if observing {
                p.observing -= 1;
                if interrupted {
                    p.download_cancelled += 1;
                } else {
                    p.download_settled += 1;
                }
            }
        });
    }
}

pub(super) struct Fetch<'a>(&'a Counters, Option<Result<()>>);

impl Fetch<'_> {
    pub(super) fn finish<T>(mut self, result: Result<T>) -> Result<T> {
        self.1 = Some(result.as_ref().map(|_| ()).map_err(|e| *e));
        result
    }
}

impl Drop for Fetch<'_> {
    fn drop(&mut self) {
        self.0.record(|s| {
            s.metadata.pending -= 1;
            match self.1 {
                Some(Ok(())) => s.metadata.verified += 1,
                Some(Err(e)) if !cancelled(e) => s.metadata.failures.record(e),
                _ => s.metadata.cancelled += 1,
            }
        });
    }
}
