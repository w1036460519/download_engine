//! HTTP(S) 通告参数与 BEP 23 紧凑地址。错误响应中的文本和访问参数都不进入诊断。
use super::{Announce, Event, Failure, Reply, Result};
use crate::bt::bencode::{self, Value};
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use url::Url;

pub(super) const MAX_BODY: usize = 256 * 1024;
const MAX_PEERS: usize = 1024;
const MAX_URL: usize = 4096;
const MAX_URLS: usize = 64;

pub(super) fn valid(url: &Url) -> bool {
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

pub(in crate::bt) fn tiers(root: &Value<'_>) -> Vec<Vec<Url>> {
    let mut seen = std::collections::HashSet::new();
    let mut parse = |entry: &Value<'_>| {
        let raw = entry.bytes().ok()?;
        if raw.len() > MAX_URL || raw.iter().any(u8::is_ascii_control) {
            return None;
        }
        let url = Url::parse(std::str::from_utf8(raw).ok()?).ok()?;
        (valid(&url) && seen.len() < MAX_URLS && seen.insert(url.clone())).then_some(url)
    };
    // 有 announce-list 时不得回落到外层 announce，私有资源也遵守此规则。
    if let Some(list) = root.get(b"announce-list") {
        return list
            .list()
            .unwrap_or_default()
            .iter()
            .take(MAX_URLS)
            .filter_map(|group| {
                let urls: Vec<_> = group
                    .list()
                    .ok()?
                    .iter()
                    .take(MAX_URLS)
                    .filter_map(&mut parse)
                    .collect();
                (!urls.is_empty()).then_some(urls)
            })
            .collect();
    }
    root.get(b"announce")
        .and_then(parse)
        .map(|url| vec![vec![url]])
        .unwrap_or_default()
}

impl Announce {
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
    pub(super) fn want(&self) -> u32 {
        if self.event == Event::Stopped { 0 } else { 50 }
    }
}

impl Reply {
    pub(super) fn new(interval: u64) -> Self {
        Self {
            delay: Duration::from_secs(interval.clamp(60, 7 * 24 * 3600)),
            id: None,
            peers: Default::default(),
        }
    }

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

    pub(super) fn parse(data: &[u8]) -> Result<Self> {
        let bad = |_| Failure::Malformed;
        let (d, tail) = bencode::dictionary_prefix(data, 8192).map_err(bad)?;
        if !tail.is_empty() {
            return Err(Failure::Malformed);
        }
        if d.get(b"failure reason").is_some() {
            return Err(Failure::Rejected);
        }
        let interval = d.field(b"interval").and_then(Value::number).map_err(bad)?;
        let minimum = d
            .get(b"min interval")
            .map(Value::number)
            .transpose()
            .map_err(bad)?
            .unwrap_or(0);
        let mut reply = Self::new(interval.max(minimum));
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
                    let ip = peer.field(b"ip").and_then(Value::bytes).map_err(bad)?;
                    let port = peer.field(b"port").and_then(Value::number).map_err(bad)?;
                    let id = peer
                        .get(b"peer id")
                        .map(|v| {
                            v.bytes()
                                .map_err(bad)?
                                .try_into()
                                .map_err(|_| Failure::Malformed)
                        })
                        .transpose()?;
                    // 普通列表只采纳数字地址，不让远端任意触发 DNS。
                    if let Some(ip) = std::str::from_utf8(ip).ok().and_then(|s| s.parse().ok()) {
                        reply.insert(
                            ip,
                            u16::try_from(port).map_err(|_| Failure::Malformed)?,
                            id,
                        )?;
                    }
                }
            }
        } else if d.get(b"peers6").is_none() {
            return Err(Failure::Malformed);
        }
        if let Some(peers) = d.get(b"peers6") {
            reply.compact(peers.bytes().map_err(bad)?, true)?;
        }
        Ok(reply)
    }
}
