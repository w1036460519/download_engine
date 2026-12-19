//! 来源请求和应答。线上的发布者 ID 是 ED2K 用户哈希，不能替换为路由节点 ID。
use super::{Addr, Cursor, Id, PLAIN, Result, Wire, id, put_id};
use crate::ed2k::LEGACY_MAX;
use std::net::Ipv4Addr;

pub(super) const SEARCH: u8 = 0x34;
pub(super) const FOUND: u8 = 0x3b;
pub(super) const PUBLISH: u8 = 0x44;
pub(super) const ACK: u8 = 0x4b;
const SIZE: u8 = 0x02;
const OPTIONS: u8 = 0xf3;
const BUDDY_ID: u8 = 0xf8;
const BUDDY_PORT: u8 = 0xfa;
const BUDDY_IP: u8 = 0xfb;
const UDP: u8 = 0xfc;
const TCP: u8 = 0xfd;
const IP: u8 = 0xfe;
const KIND: u8 = 0xff;
pub(in crate::ed2k::kad) const MAX_RESULTS: usize = 50;
pub(in crate::ed2k::kad) const MAX_BYTES: usize = 16 * 1024;

// Buddy 字符串解码得到 eMule 的四个小端字，发送回调时按原顺序写回。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::ed2k::kad) enum Kind {
    Direct,
    Udp,
    Buddy { via: Addr, wire_id: Id },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::ed2k::kad) struct Record {
    pub kind: Kind,
    pub user: Id,          // 预期的 ED2K 用户哈希，握手时再次检查
    pub address: Addr,     // 对端声明的 TCP 端点，回调类型不可直拨
    pub udp: u16,          // 来源 UDP 端口，不授予拨号权限
    pub size: Option<u64>, // 有些索引仅用长度筛选，回包不带长度
    pub large: bool,       // 来源类型 4、5、6 支持大文件
    pub options: u8,       // 连接选项，要求混淆时不可降级到明文
}

impl Record {
    pub fn supports(self, size: u64) -> bool {
        size != 0
            && self.size.is_none_or(|s| s == size)
            && (size <= LEGACY_MAX || self.large)
            && crate::ed2k::obfuscation::valid_flags(self.options)
    }
}

fn number(c: &mut Cursor<'_>, kind: u8) -> Result<Option<u64>> {
    Ok(match kind {
        1 => {
            c.take(16)?;
            None
        }
        2 => {
            c.string()?;
            None
        }
        3 => Some(u64::from(c.word()?)),
        4 => {
            c.take(4)?;
            None
        }
        8 => Some(u64::from(c.short()?)),
        9 => Some(u64::from(c.byte()?)),
        10 => {
            let len = usize::from(c.byte()?);
            c.take(len)?;
            None
        }
        11 => Some(c.offset(true)?),
        _ => return Err(Wire),
    })
}

// 不复制未知标签。不能完整解码时整包无效，合法但不支持的来源仅跳过这一项。
pub(super) fn read(c: &mut Cursor<'_>, sender: Option<Addr>) -> Result<Option<Record>> {
    let user = id(c)?;
    let count = c.byte()?;
    if count > 32 {
        return Err(Wire);
    }
    let mut tags = [None; 8];
    let mut buddy = None;
    for _ in 0..count {
        let kind = c.byte()?;
        let name = c.string()?;
        let key = match name {
            [v] => *v,
            _ => 0,
        };
        if key == BUDDY_ID && kind == 2 {
            if buddy.is_some() {
                return Err(Wire);
            }
            let value = c.string()?;
            let mut bytes = [0; 16];
            if hex::decode_to_slice(value, &mut bytes).is_err() {
                bytes = [0; 16];
            }
            buddy = Some(bytes);
            continue;
        }
        let value = if kind == 10 && key == SIZE {
            if c.byte()? != 8 {
                return Err(Wire);
            }
            Some(c.offset(true)?)
        } else {
            number(c, kind)?
        };
        if let Some(i) = [SIZE, OPTIONS, UDP, TCP, IP, KIND, BUDDY_IP, BUDDY_PORT]
            .iter()
            .position(|k| *k == key)
        {
            if tags[i].is_some() {
                return Err(Wire);
            }
            tags[i] = Some(value.ok_or(Wire)?);
        }
    }
    let [size, options, udp, tcp, ip, kind, buddy_ip, buddy_port] = tags;
    let Some(kind @ (1 | 3 | 4 | 5 | 6)) = kind else {
        return Ok(None);
    };
    let Ok(port) = u16::try_from(tcp.unwrap_or_default()) else {
        return Ok(None);
    };
    let Ok(options) = u8::try_from(options.unwrap_or_default()) else {
        return Ok(None);
    };
    if user == [0; 16] || port == 0 || size == Some(0) {
        return Ok(None);
    }
    let (ip, udp) = if let Some(from) = sender {
        // 发布者不能指定另一个 IP。索引始终使用实际观测到的 UDP 端点。
        if ip.is_some() || size.is_none() {
            return Ok(None);
        }
        (*from.ip(), from.port())
    } else {
        let Ok(ip) = u32::try_from(ip.unwrap_or_default()) else {
            return Ok(None);
        };
        let Ok(udp) = u16::try_from(udp.unwrap_or_default()) else {
            return Ok(None);
        };
        (Ipv4Addr::from(ip), udp)
    };
    let route = match kind {
        1 | 4 => Kind::Direct,
        6 if options & 8 != 0 && !matches!(udp, 0 | 53) => Kind::Udp,
        3 | 5 => {
            let (Some(wire_id), Some(host), Some(port)) = (
                buddy.filter(|v| *v != [0; 16]),
                buddy_ip.and_then(|v| u32::try_from(v).ok()),
                buddy_port.and_then(|v| u16::try_from(v).ok()),
            ) else {
                return Ok(None);
            };
            // TAG_SERVERIP 来自 Peer 的 ED2K 地址，字节序与 TAG_SOURCEIP 不同。
            let via = Addr::new(Ipv4Addr::from(host.to_le_bytes()), port);
            if !crate::ed2k::sources::valid(via)
                || crate::network::ipv4_scope(*via.ip()) != crate::network::ipv4_scope(ip)
            {
                return Ok(None);
            }
            Kind::Buddy { via, wire_id }
        }
        _ => return Ok(None),
    };
    Ok(Some(Record {
        kind: route,
        user,
        address: Addr::new(ip, port),
        udp,
        size,
        large: matches!(kind, 4..=6),
        options,
    }))
}

pub(super) fn results(c: &mut Cursor<'_>) -> Result<Vec<Record>> {
    let count = usize::from(c.short()?);
    if count > MAX_RESULTS || c.0.len() < count * 17 {
        return Err(Wire);
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if let Some(v) = read(c, None)? {
            items.push(v);
        }
    }
    Ok(items)
}

fn tag(out: &mut Vec<u8>, name: u8, value: &[u8]) {
    let kind = match value.len() {
        1 => 9,
        2 => 8,
        4 => 3,
        8 => 11,
        _ => unreachable!(),
    };
    out.extend([kind, 1, 0, name]);
    out.extend(value);
}

fn write(out: &mut Vec<u8>, r: Record, publishing: bool) {
    put_id(out, r.user);
    let (kind, extra) = match r.kind {
        Kind::Direct => (if r.large { 4 } else { 1 }, 0),
        Kind::Udp => (6, 0),
        Kind::Buddy { .. } => (if r.large { 5 } else { 3 }, 3),
    };
    out.push(4 + extra + u8::from(!publishing) + u8::from(r.size.is_some()));
    tag(out, KIND, &[kind]);
    if let Kind::Buddy { via, wire_id } = r.kind {
        tag(out, BUDDY_IP, &via.ip().octets());
        tag(out, BUDDY_PORT, &via.port().to_le_bytes());
        out.extend([2, 1, 0, BUDDY_ID, 32, 0]);
        out.extend(hex::encode_upper(wire_id).as_bytes());
    }
    tag(out, TCP, &r.address.port().to_le_bytes());
    tag(out, UDP, &r.udp.to_le_bytes());
    tag(out, OPTIONS, &[r.options]);
    if !publishing {
        tag(out, IP, &u32::from(*r.address.ip()).to_le_bytes());
    }
    if let Some(size) = r.size {
        if let Ok(n) = u32::try_from(size) {
            tag(out, SIZE, &n.to_le_bytes());
        } else {
            tag(out, SIZE, &size.to_le_bytes());
        }
    }
}

pub(super) fn search(target: Id, size: u64) -> Vec<u8> {
    let mut out = vec![PLAIN, SEARCH];
    put_id(&mut out, target);
    out.extend(0u16.to_le_bytes());
    out.extend(size.to_le_bytes());
    out
}
pub(super) fn publish(target: Id, r: Record) -> Vec<u8> {
    let mut out = vec![PLAIN, PUBLISH];
    put_id(&mut out, target);
    write(&mut out, r, true);
    out
}

pub(in crate::ed2k::kad) fn answer(local: Id, target: Id, items: &[Record]) -> Vec<u8> {
    let mut out = vec![PLAIN, FOUND];
    put_id(&mut out, local);
    put_id(&mut out, target);
    out.extend((items.len() as u16).to_le_bytes());
    for &r in items {
        write(&mut out, r, false);
    }
    out
}
pub(in crate::ed2k::kad) fn ack(target: Id, load: u8) -> Vec<u8> {
    let mut out = vec![PLAIN, ACK];
    put_id(&mut out, target);
    out.push(load);
    out
}
