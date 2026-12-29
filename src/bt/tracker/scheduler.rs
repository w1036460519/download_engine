//! 每次通告都持有网络层颁发的独立许可。没有许可时不启动 DNS 或计时。
use super::*;
use crate::{bt::bt_log, network::Discovery};
use std::sync::Arc;
use tokio::net::lookup_host;
use url::{Host, Url};

/// 一次站点请求所需的独立快照。到期排序和结果合并由 session.rs 中的 Session 负责。
pub(super) struct Request {
    pub adaptive: Option<crate::bt::adaptive::AdaptiveTimeout>,
    /// 对外站点编号，从 1 开始。日志使用此编号以隐藏 URL 中的访问参数。
    pub index: usize,
    /// 共享会话的任务引用，用于获取网络、带宽预算和日志标识。
    pub owner: Owner,
    /// 可能带有私有访问参数，日志只提取协议名。
    pub url: Arc<Url>,
    /// 本站上次返回的 Tracker ID，仅用于 HTTP(S) 请求。
    pub id: Option<Vec<u8>>,
    /// 提供 Tracker 访问策略和 HTTPS 信任配置。
    pub client: Client,
}

impl Request {
    /// 持有网络许可直到请求结束。暂停、删除或换网撤销许可时，立即放弃本轮交换。
    pub async fn run(self, lease: Discovery, message: Announce) -> Result<Response> {
        use crate::bt::adaptive::Operation;
        let udp = self.url.scheme() == "udp";
        // 站点的所有地址共享总截止，DNS 和两个数据报阶段均包含在内。
        let end = self.adaptive.map(|t| {
            tokio::time::Instant::now()
                + t.budget(if udp { Operation::Udp } else { Operation::Http })
                    .min(lease.limits.timeout)
        });
        // 撤销与回复同时就绪时优先处理撤销，避免接纳旧网络的候选。
        let exchange = self.contact(&lease, &message, end.filter(|_| udp));
        tokio::select! {
            biased;
            _ = lease.cancel.cancelled() => Err(Failure::Cancelled),
            result = async {
                match end {
                    Some(at) => tokio::time::timeout_at(at, exchange).await.unwrap_or(Err(Failure::Timeout)),
                    None => exchange.await,
                }
            } => result,
        }
    }

    /// 先检查 URL，再检查 DNS 返回的每个地址。实际拨号前再次申请地址及速率额度。
    /// 同一站点解析出的多个地址依次尝试。
    async fn contact(
        &self,
        lease: &Discovery,
        message: &Announce,
        udp_end: Option<tokio::time::Instant>,
    ) -> Result<Response> {
        let site = self;
        let url = &site.url;
        let policy = &self.client.0.settings.tracker;
        if !policy(url, None) {
            return Err(Failure::Untrusted);
        }
        // 拨号窗口已满时，不要在本地等待期间反复查询 DNS 或把排队记成网络请求。
        let network = self.owner.handle().network();
        if !network.task_scoped()
            && (network.usage().dialing >= lease.limits.dialing || network.dial_retry().is_some())
        {
            return Err(Failure::Network(NetworkError::Capacity));
        }
        let host = match url.host().ok_or(Failure::Untrusted)? {
            Host::Domain(s) => s.to_owned(),
            Host::Ipv4(a) => a.to_string(),
            Host::Ipv6(a) => a.to_string(),
        };
        let port = url.port_or_known_default().ok_or(Failure::Untrusted)?;
        let budget = self.owner.handle().bandwidth();
        use crate::bt::adaptive::Operation;
        let timeout = self
            .adaptive
            .map_or(lease.limits.attempt_timeout, |t| t.budget(Operation::Http));
        let dns = self.adaptive.map_or(timeout, |t| t.budget(Operation::Dns));
        let stage = self.adaptive.map(|t| t.budget(Operation::Udp) / 2);
        // DNS 查询和每个目标地址的交换分别计时，外层会话还可提前取消。
        let addresses = tokio::time::timeout(dns, lookup_host((host.as_str(), port)))
            .await
            .map_err(|_| Failure::Timeout)??;
        let mut error = Failure::Untrusted;
        for addr in addresses.take(lease.limits.routes) {
            if !policy(url, Some(addr)) {
                continue;
            }
            if udp_end.is_some_and(|end| end <= tokio::time::Instant::now()) {
                return Err(Failure::Timeout);
            }
            // 前面的容量检查只用于提前退出。这里才为当前地址申请拨号额度。
            lease.dial(addr)?;
            bt_log!(
                "tracker.request task={} index={} scheme={} event={:?}",
                self.owner.id().1,
                site.index,
                url.scheme(),
                message.event
            );

            let exchange = async {
                if url.scheme() == "udp" {
                    return udp::send(url, addr, message, &budget, &lease.cancel, udp_end, stage)
                        .await
                        .map(Response::Accepted);
                }
                let target = message.http(url, site.id.as_deref());
                let response = http::control_get(
                    &target,
                    addr,
                    &self.client.0.tls,
                    budget.clone(),
                    timeout,
                    wire::MAX_BODY,
                )
                .await
                .map_err(|e| match e {
                    http::HttpError::Io(io::ErrorKind::WouldBlock) => Failure::Busy,
                    http::HttpError::Io(kind) => Failure::Io(kind),
                    http::HttpError::Timeout => Failure::Timeout,
                    http::HttpError::Status(_) => Failure::Rejected,
                    _ => Failure::Malformed,
                })?;
                Reply::parse(&response)
            };
            let result = if udp_end.is_some() {
                exchange.await
            } else {
                tokio::time::timeout(timeout, exchange)
                    .await
                    .unwrap_or(Err(Failure::Timeout))
            };

            // 仅 I/O 失败或超时才换用下一个地址，站点明确拒绝时停止本轮尝试。
            match result {
                Err(e @ (Failure::Io(_) | Failure::Timeout)) => error = e,
                result => return result,
            }
        }
        Err(error)
    }
}
