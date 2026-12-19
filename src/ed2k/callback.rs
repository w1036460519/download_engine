//! 三种原生回调共用通道准入、入站交接和失败归因。具体请求与对端身份由各自的协议驱动核对。
use super::{Ed2kError, Result, Task};
use crate::{
    Direction,
    network::{
        CallbackAttempt, ChannelLease, Endpoint, Failure, Handshake, Incoming, NetworkError, Path,
        Route, SourceSpec, direct::Link,
    },
};
use std::{collections::HashMap, hash::Hash, num::NonZeroUsize, time::Duration};
use tokio::time::{Instant, timeout_at};

/// 已发送的原生请求不回显本地编号。即使等待方取消，也保留一分钟静默期。
/// Server 按服务器与 Low ID 计，Kad 按用户与回调路径计，双方不共享记录。
pub(super) struct Cooldown<K>(HashMap<K, Instant>);

impl<K> Default for Cooldown<K> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<K: Eq + Hash> Cooldown<K> {
    const CAPACITY: usize = 4096;

    pub(super) fn check(&mut self, key: K, active: usize) -> Result<()> {
        let now = Instant::now();
        self.0.retain(|_, until| *until > now);
        if let Some(&until) = self.0.get(&key) {
            return Err(NetworkError::RetryAt(until).into());
        }
        if active + self.0.len() >= Self::CAPACITY {
            return Err(NetworkError::Capacity.into());
        }
        Ok(())
    }

    pub(super) fn sent(&mut self, key: K, now: Instant) {
        self.0.insert(key, now + Duration::from_secs(60));
    }
}

fn endpoint(route: Route) -> Endpoint {
    Endpoint::Ed2k {
        verified: None,
        server: (route.path == Path::ServerCallback).then_some(route.address),
    }
}

pub(super) async fn reserve(
    task: &Task,
    route: Route,
    scope: u64,
    epoch: u64,
    deadline: Instant,
    until: Instant,
) -> Result<(Link, CallbackAttempt)> {
    let open = async {
        let source = task
            .h
            .register_source(
                task.id,
                SourceSpec {
                    epoch,
                    endpoint: endpoint(route),
                    scope,
                    routes: vec![route],
                    expires: deadline,
                    private: false,
                    invitation: None,
                },
            )
            .await?;
        let main = task.h.channel(source, Direction::Download).await?;
        let attempt = main.reserve_callback(until)?;
        Ok((
            Link {
                source,
                main,
                direction: Direction::Download,
                up: None,
            },
            attempt,
        ))
    };
    timeout_at(until, open)
        .await
        .map_err(|_| Ed2kError::Timeout)?
}

// 仅在身份、来源及本轮授权已复核后调用。握手声明不能作为可复用的认证身份。
pub(super) fn commit(permit: Incoming, main: &ChannelLease, route: Route) -> Result<()> {
    let id = permit.id();
    let proof = Handshake {
        endpoint: endpoint(route),
        node: None,
        streams: NonZeroUsize::MIN,
    };
    if permit.accept_path(main, proof, route.path)? != id {
        return Err(Ed2kError::Cancelled);
    }
    Ok(())
}

pub(super) fn finish<T>(attempt: CallbackAttempt, sent: bool, result: Result<T>) -> Result<T> {
    match &result {
        Err(Ed2kError::Timeout) if sent => attempt.fail(Failure::Timeout),
        Err(Ed2kError::Handshake) => attempt.fail(Failure::Credentials),
        Err(Ed2kError::Io(_)) if sent => attempt.fail(Failure::Unreachable),
        _ => (),
    }
    result
}
