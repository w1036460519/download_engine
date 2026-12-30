//! BEP 11 的地址和标志分别编码。拒绝不完整的列表，整个增量校验完毕才交给候选表。
use crate::bt::{
    BtError::Wire,
    Result,
    bencode::{self, Value},
    wire::frame,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

pub(super) const BATCH: usize = 50;
const INITIAL: usize = 256;
const MAX_BYTES: usize = 8192;

#[derive(Default, Debug)]
pub(super) struct Delta {
    pub added: BTreeSet<SocketAddr>, // 所有标志都是对方的提示，不据此授予能力
    pub dropped: BTreeSet<SocketAddr>, // 只移除当前通告方自己的引荐
}

fn fields<'a>(dict: &Value<'a>, key: &[u8]) -> Result<&'a [u8]> {
    dict.get(key)
        .map(Value::bytes)
        .transpose()
        .map_err(|_| Wire)
        .map(Option::unwrap_or_default)
}

fn decode(
    raw: &[u8],
    v6: bool,
    out: &mut BTreeSet<SocketAddr>,
    limit: usize,
    tolerant: bool,
) -> Result<()> {
    let width = if v6 { 18 } else { 6 };
    if !raw.len().is_multiple_of(width) || out.len() + raw.len() / width > limit {
        return Err(Wire);
    }
    for entry in raw.chunks_exact(width) {
        let bytes = &entry[..width - 2];
        let ip = if v6 {
            let b: [u8; 16] = bytes.try_into().map_err(|_| Wire)?;
            let ip = Ipv6Addr::from(b);
            if ip.to_ipv4_mapped().is_some() {
                if tolerant {
                    continue;
                }
                return Err(Wire);
            }
            IpAddr::V6(ip)
        } else {
            let b: [u8; 4] = bytes.try_into().map_err(|_| Wire)?;
            IpAddr::V4(Ipv4Addr::from(b))
        };
        let port = u16::from_be_bytes([entry[width - 2], entry[width - 1]]);
        if !out.insert(SocketAddr::new(ip, port)) && !tolerant {
            return Err(Wire);
        }
    }
    Ok(())
}

pub(super) fn parse(body: &[u8], initial: bool) -> Result<Delta> {
    parse_delta(body, initial, false)
}
pub(super) fn additions(body: &[u8], initial: bool) -> Result<Delta> {
    parse_delta(body, initial, true)
}
fn parse_delta(body: &[u8], initial: bool, additions_only: bool) -> Result<Delta> {
    if body.len() > MAX_BYTES {
        return Err(Wire);
    }
    let (dict, tail) = bencode::dictionary_prefix(body, 64).map_err(|_| Wire)?;
    if !tail.is_empty() {
        return Err(Wire);
    }
    let limit = if initial { INITIAL } else { BATCH };
    let mut result = Delta::default();
    let mut entries = 0;
    for (v6, added, flags, dropped) in [
        (false, &b"added"[..], &b"added.f"[..], &b"dropped"[..]),
        (true, &b"added6"[..], &b"added6.f"[..], &b"dropped6"[..]),
    ] {
        if additions_only {
            let Ok(list) = fields(&dict, added) else {
                continue;
            };
            let width = if v6 { 18 } else { 6 };
            if !list.len().is_multiple_of(width) {
                continue;
            }
            entries += list.len() / width;
            if entries > limit {
                return Err(Wire);
            }
            decode(list, v6, &mut result.added, limit, true)?;
            continue;
        }
        let list = fields(&dict, added)?;
        if let Some(field) = dict.get(flags)
            && field.bytes().map_err(|_| Wire)?.len() != list.len() / if v6 { 18 } else { 6 }
        {
            return Err(Wire);
        }
        decode(list, v6, &mut result.added, limit, false)?;
        decode(
            fields(&dict, dropped)?,
            v6,
            &mut result.dropped,
            limit,
            false,
        )?;
    }
    if ![&b"added"[..], b"added6", b"dropped", b"dropped6"]
        .iter()
        .any(|key| dict.get(key).is_some())
        || !result.added.is_disjoint(&result.dropped)
    {
        return Err(Wire);
    }
    Ok(result)
}

fn pack(addr: SocketAddr, out: &mut Vec<u8>) {
    match addr.ip() {
        IpAddr::V4(ip) => out.extend(ip.octets()),
        IpAddr::V6(ip) => out.extend(ip.octets()),
    }
    out.extend(addr.port().to_be_bytes());
}
fn field(out: &mut Vec<u8>, name: &str, data: &[u8]) {
    if !data.is_empty() {
        out.extend(format!("{}:{name}{}:", name.len(), data.len()).bytes());
        out.extend(data);
    }
}

// 单个接收者独立保留已送达快照。没有成功写出的变更不得进入快照。
pub(super) struct Update {
    pub packet: Vec<u8>,            // 使用对端协商的扩展编号
    pub next: BTreeSet<SocketAddr>, // 写完后替换该接收者的快照
}
pub(super) fn diff(
    id: u8,
    sent: &BTreeSet<SocketAddr>,
    live: &BTreeMap<SocketAddr, u8>,
) -> Option<Update> {
    let added: Vec<_> = live
        .keys()
        .filter(|a| !sent.contains(a))
        .take(BATCH)
        .copied()
        .collect();
    let dropped: Vec<_> = sent
        .iter()
        .filter(|a| !live.contains_key(a))
        .take(BATCH)
        .copied()
        .collect();
    if added.is_empty() && dropped.is_empty() {
        return None;
    }
    let mut next = sent.clone();
    let mut body = vec![id, b'd'];
    for (v6, name, flags) in [(false, "added", "added.f"), (true, "added6", "added6.f")] {
        let mut addresses = Vec::new();
        let mut hints = Vec::new();
        for &addr in added.iter().filter(|a| a.is_ipv6() == v6) {
            pack(addr, &mut addresses);
            hints.push(live[&addr]);
            next.insert(addr);
        }
        field(&mut body, name, &addresses);
        field(&mut body, flags, &hints);
    }
    for (v6, name) in [(false, "dropped"), (true, "dropped6")] {
        let mut addresses = Vec::new();
        for &addr in dropped.iter().filter(|a| a.is_ipv6() == v6) {
            pack(addr, &mut addresses);
            next.remove(&addr);
        }
        field(&mut body, name, &addresses);
    }
    body.push(b'e');
    Some(Update {
        packet: frame(20, &body),
        next,
    })
}
