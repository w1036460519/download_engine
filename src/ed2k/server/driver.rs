//! 单驱动串行拨号。每个地址单独退避，暂停、地址策略和本地额度不会累计远端失败。
use super::{
    Catalog, Session, Settings, State, Target,
    exchange::{Online, Pace},
    transport::{self, Transport},
    wire::{self, Event},
};
use crate::{
    Bandwidth, Direction, Error,
    ed2k::{Ed2kError, Result},
    network::{NetworkError, ServerAttempt, ServerLease, direct::CryptoWorkers},
};
use std::{collections::HashMap, net::SocketAddrV4, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::TcpStream,
    sync::watch,
    time::{Instant, sleep_until, timeout},
};

const STABLE: Duration = Duration::from_secs(60);
const LOCAL_RETRY: Duration = Duration::from_secs(1);

struct Candidate {
    target: Target,                        // 仅来自调用方提供的列表
    failures: u8,                          // 连续登录失败或短连接次数
    backoff: Option<(Instant, Ed2kError)>, // 远端故障的最早重试时间和原因
}

impl Candidate {
    fn failed(&mut self, reason: Ed2kError, stable: bool) {
        if stable {
            self.failures = 0;
        }
        self.failures = self.failures.saturating_add(1);
        let delay = Duration::from_secs((15 * u64::from(self.failures)).min(300));
        self.backoff = Some((Instant::now() + delay, reason));
    }
}

enum Plan<'a> {
    Dial(usize, ServerAttempt<'a>),
    Wait(Instant, SocketAddrV4, Ed2kError),
}

// 遍历时跳过冷却、未授权和单 IP 额度已满的地址。所有地址都不可用时只设一个计时器。
fn plan<'a>(
    lease: &'a ServerLease,
    settings: &Settings,
    candidates: &[Candidate],
    fits: bool,
    obfuscated_fits: bool,
) -> std::result::Result<Plan<'a>, NetworkError> {
    let mut next = None;
    for (index, candidate) in candidates.iter().enumerate() {
        let Target {
            server,
            remote,
            obfuscated,
        } = candidate.target;
        let now = Instant::now();
        let (at, reason) = if let Some(wait) = candidate.backoff.filter(|(at, _)| *at > now) {
            wait
        } else if !fits || obfuscated && !obfuscated_fits {
            (now + LOCAL_RETRY, Error::InvalidInput.into())
        } else if !(settings.allow)(server) || remote != server && !(settings.allow)(remote) {
            (now + LOCAL_RETRY, NetworkError::Policy.into())
        } else {
            match lease.begin(remote.into()) {
                Ok(link) => return Ok(Plan::Dial(index, link)),
                Err(NetworkError::Capacity) => (now + LOCAL_RETRY, NetworkError::Capacity.into()),
                Err(error) => return Err(error),
            }
        };
        if next.is_none_or(|(earliest, _, _)| at < earliest) {
            next = Some((at, remote, reason));
        }
    }
    let (at, server, reason) = next.ok_or(Error::InvalidInput)?;
    Ok(Plan::Wait(at, server, reason))
}

pub(super) type Updates = watch::Receiver<Option<Vec<SocketAddrV4>>>;

// 在下一次选址时合并，保留同一目标的退避。已登录会话不因配置变化中断。
fn reconcile(candidates: &mut Vec<Candidate>, targets: Vec<Target>) {
    candidates.retain(|c| targets.iter().any(|t| t.server == c.target.server));
    for target in targets {
        if !candidates.iter().any(|c| c.target.server == target.server) {
            candidates.push(Candidate {
                target,
                failures: 0,
                backoff: None,
            });
        }
    }
}

pub(super) async fn run(
    lease: &ServerLease,
    settings: &Settings,
    (targets, policy, mut updates): (Vec<Target>, super::Policy, Option<Updates>),
    bw: &Bandwidth,
    state: &watch::Sender<State>,
    catalog: &Catalog,
    workers: &CryptoWorkers,
) {
    let mut budgets = HashMap::new();
    let login = wire::login(settings, catalog.peer_crypt);
    let mut changes = lease.changes();
    let mut candidates = Vec::new();
    reconcile(&mut candidates, targets);
    let mut waiting = None;
    while !lease.cancel.is_cancelled() {
        changes.borrow_and_update();
        if lease.paused() {
            state.send_replace(State::Paused);
            tokio::select! {
                _ = lease.cancel.cancelled() => break,
                _ = changes.changed() => continue,
            }
        }
        if let Some(rx) = updates.as_mut()
            && rx.has_changed().unwrap_or(false)
        {
            let Some(servers) = rx.borrow_and_update().clone() else {
                break;
            };
            let mut new_settings = settings.clone();
            new_settings.servers = servers;
            let Ok(next) = new_settings.targets(&policy) else {
                break;
            };
            reconcile(&mut candidates, next);
        }
        // 最短的 ID 回复为 6 字节帧头加 4 字节 ID，预算无法容纳时不发起空拨号。
        let fits = bw.fits_control(Direction::Upload, login.len())
            && bw.fits_control(Direction::Download, 10);
        let (index, link) = match plan(lease, settings, &candidates, fits, transport::fits(bw)) {
            Ok(Plan::Dial(index, link)) => (index, link),
            Ok(Plan::Wait(retry_at, server, reason)) => {
                // 本地额度不足时每秒重新评估，只记原因变化。
                if waiting != Some((server, reason)) {
                    waiting = Some((server, reason));
                    crate::ed2k::diagnostics::record(
                        None,
                        "server_wait",
                        true,
                        format_args!(
                            "reason={reason:?} retry_ms={}",
                            retry_at
                                .saturating_duration_since(Instant::now())
                                .as_millis()
                        ),
                    );
                }
                state.send_replace(State::Waiting {
                    server,
                    reason,
                    retry_at,
                });
                tokio::select! {
                    _ = lease.cancel.cancelled() => break,
                    _ = changes.changed() => continue,
                    _ = async {
                        if let Some(rx) = &mut updates {
                            if rx.changed().await.is_ok() { rx.mark_changed(); }
                            else { updates = None; }
                        }
                    }, if updates.is_some() => continue,
                    _ = sleep_until(retry_at) => continue,
                }
            }
            Err(NetworkError::Stale) => continue,
            Err(_) => break,
        };
        waiting = None;
        let candidate = &mut candidates[index];
        let result = tokio::select! {
            biased;
            _ = link.cancel.cancelled() => continue,
            result = async {
                let (socket, session) = sign_in(&link, candidate.target, &login, bw, state, workers).await?;
                link.connected()?;
                crate::ed2k::diagnostics::record(None,"login",false,format_args!("server={index} generation={} low_id={}",session.generation,session.low_id()));
                let pace = budgets.entry(*candidate.target.server.ip()).or_insert_with(Pace::default);
                Online { link: &link, catalog, bw, state, idle: settings.keep_alive }
                    .serve(socket, session, pace).await
            } => result,
        };
        if let Err(reason) = result
            && !link.cancel.is_cancelled()
        {
            let stable = matches!(*state.borrow(), State::Online(s) if s.since.elapsed() >= STABLE);
            candidate.failed(reason, stable);
            crate::ed2k::diagnostics::record(
                None,
                "server_failure",
                true,
                format_args!(
                    "server={index} generation={} failures={} reason={reason:?}",
                    link.generation, candidate.failures
                ),
            );
        }
    }
}

async fn sign_in(
    link: &ServerAttempt<'_>,
    target: Target,
    login: &[u8],
    bw: &Bandwidth,
    state: &watch::Sender<State>,
    workers: &CryptoWorkers,
) -> Result<(Transport, Session)> {
    let Target {
        server,
        remote,
        obfuscated,
    } = target;
    state.send_replace(State::Connecting(remote));
    // 建连、发送登录和等待首个有效 ID 共享一个截止时间。欢迎行和状态帧不能续期。
    timeout(link.timeout, async {
        let tcp = TcpStream::connect(remote).await?;
        if obfuscated {
            state.send_replace(State::Negotiating(remote));
        }
        let mut socket = Transport::open(tcp, link, bw, obfuscated.then_some(workers)).await?;
        state.send_replace(State::LoggingIn(remote));
        socket.output.send(link, bw, login).await?;
        let mut statistics = None;
        loop {
            let protocol = socket.input.read_u8().await?;
            match wire::receive(link, &mut socket.input, bw, protocol).await? {
                Event::Assigned(id, flags) => {
                    let session = Session {
                        server,
                        remote,
                        obfuscated,
                        generation: link.generation,
                        since: Instant::now(),
                        id,
                        flags,
                        statistics,
                    };
                    return Ok((socket, session));
                }
                Event::Statistics(stats) => statistics = Some(stats),
                Event::Reject => return Err(Ed2kError::ServerRejected),
                Event::Sources(..) | Event::Callback(..) | Event::Ignore => (),
            }
        }
    })
    .await
    .map_err(|_| Ed2kError::Timeout)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changing_candidates_preserves_backoff_and_adds_due_addresses_once() {
        let target = |port| {
            let server = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, port);
            Target {
                server,
                remote: server,
                obfuscated: false,
            }
        };
        let mut candidates = Vec::new();
        reconcile(&mut candidates, vec![target(4661), target(4662)]);
        candidates[1].failed(Ed2kError::Timeout, false);
        let deadline = candidates[1].backoff;
        reconcile(
            &mut candidates,
            vec![target(4662), target(4663), target(4663)],
        );
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].target.server.port(), 4662);
        assert_eq!(candidates[0].backoff, deadline);
        assert_eq!(candidates[0].failures, 1);
        assert_eq!(candidates[1].backoff, None);
        assert_eq!(candidates[1].failures, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stable_session_restarts_only_its_own_server_delay() {
        let candidate = |port| {
            let server = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, port);
            Candidate {
                target: Target {
                    server,
                    remote: server,
                    obfuscated: false,
                },
                failures: 0,
                backoff: None,
            }
        };
        let (mut a, mut b) = (candidate(4661), candidate(4662));
        let now = Instant::now();
        a.failed(Ed2kError::Timeout, false);
        b.failed(Ed2kError::ServerRejected, false);
        tokio::time::advance(Duration::from_secs(15)).await;
        a.failed(Ed2kError::Timeout, false);
        assert_eq!(a.backoff.unwrap().0, now + Duration::from_secs(45));
        assert_eq!(
            b.backoff,
            Some((now + Duration::from_secs(15), Ed2kError::ServerRejected))
        );
        tokio::time::advance(Duration::from_secs(30) + STABLE).await;
        a.failed(Ed2kError::Timeout, true);
        b.failed(Ed2kError::Timeout, false);
        assert_eq!(
            a.backoff.unwrap().0,
            Instant::now() + Duration::from_secs(15)
        );
        assert_eq!(
            b.backoff.unwrap().0,
            Instant::now() + Duration::from_secs(30)
        );
        for _ in 0..300 {
            b.failed(Ed2kError::Timeout, false);
        }
        assert_eq!(
            b.backoff.unwrap().0,
            Instant::now() + Duration::from_secs(300)
        );
    }
}
