//! HTTP(S) 通告参数与 BEP 23 紧凑地址。错误响应中的文本和访问参数都不进入诊断。
use super::{Announce, Event, Failure, MAX_TRACKERS, Reply, Response, Result, Retry};
use crate::bt::bencode::{self, Value};
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use url::Url;

/// 单次 HTTP(S) 响应正文的字节上限，读取时即限制缓冲区大小。
pub(super) const MAX_BODY: usize = 256 * 1024;
/// 单份回复允许的候选数量，解析后还要应用网络层的来源预算。
const MAX_PEERS: usize = 1024;
/// 单个 Tracker URL 的字节上限。
const MAX_URL: usize = 4096;
/// 分层列表的输入条数预算，重复项和无效项也消耗预算。
const MAX_TRACKER_HINTS: usize = 4096;

/// 为地址去重生成规范 URL，保留区分站点和访问权限的路径及查询参数。
pub(in crate::bt) fn parse_url(raw: &str) -> Option<Url> {
    let mut url = Url::parse(raw).ok()?;
    // url 已对 HTTP(S) 做主机规范化。UDP 的域名也不区分大小写，路径和参数仍需逐字匹配。
    if url.scheme() == "udp"
        && let Some(url::Host::Domain(domain)) = url.host()
        && domain.bytes().any(|b| b.is_ascii_uppercase())
    {
        let host = domain.to_ascii_lowercase();
        url.set_host(Some(&host)).ok()?;
    }
    Some(url)
}

/// 检查协议、端口及保留参数，避免外部 URL 覆盖本次通告的身份和进度。
pub(in crate::bt) fn valid(url: &Url) -> bool {
    /// 由客户端控制的查询参数。对解码后的参数名忽略 ASCII 大小写进行匹配。
    const RESERVED: [&str; 13] = [
        "info_hash",
        "peer_id",
        "port",
        "uploaded",
        "downloaded",
        "left",
        "compact",
        "event",
        "key",
        "trackerid",
        "numwant",
        "no_peer_id",
        "ip",
    ];
    matches!(url.scheme(), "udp" | "http" | "https")
        && url.host().is_some()
        && url.as_str().len() <= MAX_URL
        && url.port_or_known_default().is_some_and(|p| p != 0)
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && !url
            .query_pairs()
            .any(|(k, _)| RESERVED.iter().any(|s| k.eq_ignore_ascii_case(s)))
}

/// 解析种子的分层列表，在全部层之间去重并保留首次出现的位置。
pub(in crate::bt) fn tiers(root: &Value<'_>) -> Vec<Vec<Url>> {
    let parse = |entry: &Value<'_>| {
        let raw = entry.bytes().ok()?;
        if raw.len() > MAX_URL || raw.iter().any(u8::is_ascii_control) {
            return None;
        }
        let url = parse_url(std::str::from_utf8(raw).ok()?)?;
        valid(&url).then_some(url)
    };
    // 有 announce-list 时不得回落到外层 announce，私有资源也遵守此规则。
    if let Some(list) = root.get(b"announce-list") {
        let mut seen = std::collections::HashSet::new();
        let mut tiers = Vec::new();
        // 所有层共享解析预算，另用去重后的站点数限制实际保留的地址。
        let mut remaining = MAX_TRACKER_HINTS;
        for group in list
            .list()
            .unwrap_or_default()
            .iter()
            .take(MAX_TRACKER_HINTS)
        {
            let mut urls = Vec::new();
            for entry in group.list().unwrap_or_default() {
                if remaining == 0 || seen.len() >= MAX_TRACKERS {
                    break;
                }
                remaining -= 1;
                if let Some(url) = parse(entry)
                    && seen.insert(url.clone())
                {
                    urls.push(url);
                }
            }
            if !urls.is_empty() {
                tiers.push(urls);
            }
            if remaining == 0 || seen.len() >= MAX_TRACKERS {
                break;
            }
        }
        return tiers;
    }
    root.get(b"announce")
        .and_then(parse)
        .map(|url| vec![vec![url]])
        .unwrap_or_default()
}

impl Announce {
    /// 在原有查询参数后追加通告字段，哈希和 Peer ID 按原始字节编码。
    pub(super) fn http(&self, base: &Url, id: Option<&[u8]>) -> Url {
        use percent_encoding::{NON_ALPHANUMERIC, percent_encode};
        let mut url = base.clone();
        let mut query = base.query().unwrap_or_default().to_owned();
        if !query.is_empty() && !query.ends_with('&') {
            query.push('&');
        }
        query.push_str(&format!("info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}&key={:08x}",
            percent_encode(&self.hash,NON_ALPHANUMERIC),percent_encode(&self.peer_id,NON_ALPHANUMERIC),
            self.port,self.up,self.down,self.left,self.want(),self.key));
        query.push_str(match self.event {
            Event::Started => "&event=started",
            Event::Completed => "&event=completed",
            Event::Stopped => "&event=stopped",
            Event::Regular => "",
        });
        if let Some(id) = id {
            query.push_str("&trackerid=");
            query.push_str(&percent_encode(id, NON_ALPHANUMERIC).to_string());
        }
        url.set_query(Some(&query));
        url
    }
    /// 停止时不索取候选，其余事件向站点请求 50 个地址。
    pub(super) fn want(&self) -> u32 {
        if self.event == Event::Stopped { 0 } else { 50 }
    }
}

impl Retry {
    /// 部分站点把分钟数编码为数字字符串。无效值交给原有失败退避处理。
    fn parse(value: &Value<'_>) -> Option<Self> {
        let minutes = if let Ok(bytes) = value.bytes() {
            if bytes == b"never" {
                return Some(Self::Never);
            }
            if !bytes.iter().all(u8::is_ascii_digit) {
                return None;
            }
            std::str::from_utf8(bytes).ok()?.parse().ok()?
        } else {
            value.number().ok()?
        };
        (minutes > 0).then_some(Self::Minutes(minutes))
    }

    /// BEP 31 的分钟数统一转成秒。never 只影响当前会话，不产生等待时长。
    pub(super) fn seconds(self) -> Option<u64> {
        match self {
            Self::Minutes(minutes) => Some(minutes.saturating_mul(60)),
            Self::Never => None,
        }
    }

    /// 本地七天上限只约束实际调度，不改写站点原始要求。
    pub(super) fn delay(self) -> Option<Duration> {
        self.seconds()
            .map(|secs| Duration::from_secs(secs.min(7 * 24 * 3600)))
    }
}

impl Reply {
    /// 初始化仅需协议必填的通告间隔，各协议按收到的字段补充站点信息。
    pub(super) fn new(interval: u64) -> Self {
        Self {
            interval,
            min_interval: None,
            id: None,
            peers: Default::default(),
        }
    }

    /// HTTP(S) 和 UDP 共用相同的重询限制，防止零间隔导致持续请求。
    pub(super) fn delay(&self) -> Duration {
        let seconds = self.interval.max(self.min_interval.unwrap_or(0));
        Duration::from_secs(seconds.clamp(60, 7 * 24 * 3600))
    }

    /// 按规范 IP 和端口合并同一回复中的重复地址，拒绝同一地址声明的冲突身份。
    fn insert(&mut self, ip: IpAddr, port: u16, id: Option<[u8; 20]>) -> Result<()> {
        let ip = ip.to_canonical();
        if ip.is_unspecified()
            || ip.is_multicast()
            || port == 0
            || matches!(ip,IpAddr::V4(a) if a.is_broadcast())
        {
            return Ok(());
        }
        if self.peers.len() >= MAX_PEERS {
            return Err(Failure::Malformed);
        }
        let value = self.peers.entry(SocketAddr::new(ip, port)).or_insert(id);
        if value.is_some() && id.is_some() && *value != id {
            return Err(Failure::Malformed);
        }
        *value = value.or(id);
        Ok(())
    }

    /// 解码紧凑地址列表。每项包含 IP 和两个端口字节，IPv4 占 6 字节，IPv6 占 18 字节。
    pub(super) fn compact(&mut self, data: &[u8], v6: bool) -> Result<()> {
        let width = if v6 { 18 } else { 6 };
        if !data.len().is_multiple_of(width) || data.len() / width > MAX_PEERS {
            return Err(Failure::Malformed);
        }
        for addr in data.chunks_exact(width) {
            let ip = if v6 {
                let octets: [u8; 16] = addr[..16].try_into().map_err(|_| Failure::Malformed)?;
                IpAddr::V6(Ipv6Addr::from(octets))
            } else {
                IpAddr::V4(Ipv4Addr::new(addr[0], addr[1], addr[2], addr[3]))
            };
            self.insert(
                ip,
                u16::from_be_bytes([addr[width - 2], addr[width - 1]]),
                None,
            )?;
        }
        Ok(())
    }

    /// 校验 HTTP(S) 返回的字典。可选的最小间隔、人数缺失或无效时仍接收有效候选。
    pub(super) fn parse(data: &[u8]) -> Result<Response> {
        let bad = |_| Failure::Malformed;
        // 仅去除字典外的空白和可选 UTF-8 BOM，不搜索任意嵌套字典。
        let data = data.trim_ascii_start();
        let data = data
            .strip_prefix(b"\xef\xbb\xbf")
            .unwrap_or(data)
            .trim_ascii_start();
        let (d, tail) = bencode::dictionary_prefix(data, 8192).map_err(bad)?;
        if !tail.trim_ascii().is_empty() {
            return Err(Failure::Malformed);
        }
        if d.get(b"failure reason").is_some() {
            return d
                .get(b"retry in")
                .and_then(Retry::parse)
                .map(Response::Rejected)
                .ok_or(Failure::Rejected);
        }
        let interval = d.field(b"interval").and_then(Value::number).map_err(bad)?;
        let mut reply = Self::new(interval);
        reply.min_interval = d.get(b"min interval").and_then(|v| v.number().ok());
        if let Some(id) = d.get(b"tracker id") {
            let raw = id.bytes().map_err(bad)?;
            if raw.len() > 256 {
                return Err(Failure::Malformed);
            }
            reply.id = Some(raw.to_vec());
        }
        if let Some(peers) = d.get(b"peers") {
            if let Ok(data) = peers.bytes() {
                reply.compact(data, false)?;
            } else {
                let list = peers.list().map_err(bad)?;
                if list.len() > MAX_PEERS {
                    return Err(Failure::Malformed);
                }
                for peer in list {
                    // 列表元素已经被 bencode 完整分隔，单项错误不影响其余节点。
                    let Some(ip) = peer
                        .get(b"ip")
                        .and_then(|v| v.bytes().ok())
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(|s| s.parse().ok())
                    else {
                        continue;
                    };
                    let Some(port) = peer
                        .get(b"port")
                        .and_then(|v| v.number().ok())
                        .and_then(|n| u16::try_from(n).ok())
                    else {
                        continue;
                    };
                    let id = match peer.get(b"peer id") {
                        Some(v) => match v.bytes().ok().and_then(|b| b.try_into().ok()) {
                            Some(id) => Some(id),
                            None => continue,
                        },
                        None => None,
                    };
                    reply.insert(ip, port, id)?;
                }
            }
        } else if d.get(b"peers6").is_none() {
            return Err(Failure::Malformed);
        }
        if let Some(peers) = d.get(b"peers6") {
            reply.compact(peers.bytes().map_err(bad)?, true)?;
        }
        Ok(Response::Accepted(reply))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_peers_survive_padding_and_broken_siblings() {
        let body=b" \xef\xbb\xbf\nd8:intervali60e5:peersli7ed2:ip9:127.0.0.14:porti70000eed2:ip9:127.0.0.14:porti6881ee3:badee\r\n";
        let Ok(Response::Accepted(reply)) = Reply::parse(body) else {
            panic!("expected dictionary")
        };
        assert_eq!(reply.peers.len(), 1);
        assert!(reply.peers.contains_key(&"127.0.0.1:6881".parse().unwrap()));
        assert!(Reply::parse(&[body.as_slice(), b"de"].concat()).is_err());
    }

    #[test]
    fn retry_in_accepts_numeric_strings_and_bounds_large_delays() {
        for (value, seconds, delay) in [
            ("1:5", 300, 300),
            ("i1e", 60, 60),
            ("i10081e", 604860, 604800),
            ("20:18446744073709551615", u64::MAX, 604800),
        ] {
            let body = format!("d14:failure reason4:busy8:retry in{value}e");
            let Ok(Response::Rejected(retry)) = Reply::parse(body.as_bytes()) else {
                panic!("未识别重试时间 {value}");
            };
            assert_eq!(retry.seconds(), Some(seconds));
            assert_eq!(retry.delay(), Some(Duration::from_secs(delay)));
        }
    }

    #[test]
    fn invalid_retry_in_keeps_normal_rejection_and_success_ignores_it() {
        for value in ["i0e", "i-1e", "0:", "3:bad", "le"] {
            let body = format!("d14:failure reason4:busy8:retry in{value}e");
            assert!(matches!(
                Reply::parse(body.as_bytes()),
                Err(Failure::Rejected)
            ));
        }
        let response = b"d8:intervali90e5:peers0:8:retry in5:nevere";
        assert!(
            matches!(Reply::parse(response), Ok(Response::Accepted(r)) if r.delay() == Duration::from_secs(90))
        );
    }
}
