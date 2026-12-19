//! 独立 SX 请求、回复。SX1 依赖握手版本，SX2 显式携带版本。条数和总长度必须吻合。
use super::{Addr, Hash, Item};
use crate::ed2k::{
    Ed2kError::Wire,
    Result,
    hello::Capabilities,
    sources::valid,
    wire::{Cursor, Frame, Op, SX1_REQ, SX1_RES, SX2_REQ, SX2_RES},
};
use std::net::Ipv4Addr;

const MAX: usize = 501; // 上游在写入第 501 条后停止
pub(super) const LEGACY: u8 = 3;
const MODERN: u8 = 4;

#[derive(Clone, Copy)]
pub(super) enum Format {
    Legacy(u8), // 版本随 Hello 或 MuleInfo 协商
    Modern(u8), // 应答版本不得大于请求上限
}

impl Format {
    pub fn choose(caps: Capabilities) -> Option<Self> {
        if caps.sx2 {
            Some(Self::Modern(MODERN))
        } else if (1..=4).contains(&caps.sx1) {
            Some(Self::Legacy(caps.sx1))
        } else {
            None
        }
    }
    pub fn request(self, hash: Hash) -> (Op, Vec<u8>) {
        match self {
            Self::Modern(n) => (SX2_REQ, [&[n, 0, 0][..], &hash].concat()),
            Self::Legacy(_) => (SX1_REQ, hash.to_vec()),
        }
    }

    pub fn requested(frame: &Frame, caps: Capabilities, hash: Hash) -> Option<Self> {
        let (format, file) = match frame.op {
            SX2_REQ if caps.sx2 => {
                let [version, 0, 0, rest @ ..] = frame.data.as_slice() else {
                    return None;
                };
                if *version == 0 {
                    return None;
                }
                (Self::Modern((*version).min(MODERN)), rest)
            }
            SX1_REQ if (1..=4).contains(&caps.sx1) => {
                (Self::Legacy(caps.sx1.min(LEGACY)), frame.data.as_slice())
            }
            _ => return None,
        };
        (file == hash).then_some(format)
    }

    pub fn parse(self, frame: &Frame, hash: Hash) -> Result<Vec<Item>> {
        let mut c = Cursor(&frame.data);
        let mut version = match (self, frame.op) {
            (Self::Modern(max), SX2_RES) => {
                let v = c.byte()?;
                if !(1..=max).contains(&v) {
                    return Err(Wire);
                }
                v
            }
            (Self::Legacy(v), SX1_RES) => v,
            _ => return Err(Wire),
        };
        if c.fixed::<16>()? != hash {
            return Err(Wire);
        }
        let count = usize::from(c.short()?);
        if count > MAX {
            return Err(Wire);
        }
        if matches!(self, Self::Legacy(4)) && c.0.len() == count * 28 {
            version = 3;
        }
        let size = match version {
            1 => 12,
            2 | 3 => 28,
            4 => 29,
            _ => return Err(Wire),
        };
        if c.0.len() != count * size {
            return Err(Wire);
        }
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let id = c.word()?;
            let port = c.short()?;
            c.take(6)?; // 不借用他人声明的服务器身份或回调权限
            let user = if version >= 2 {
                Some(c.fixed::<16>()?)
            } else {
                None
            };
            let crypt = if version >= 4 { c.byte()? } else { 0 };
            let ip = if version >= 3 {
                Ipv4Addr::from(id)
            } else {
                Ipv4Addr::from(id.to_le_bytes())
            };
            let addr = Addr::new(ip, port);
            // Low ID 只在原服务器上下文有意义，不能解释为 TCP 目标。
            if id < 1 << 24
                || !valid(addr)
                || user == Some([0; 16])
                || !crate::ed2k::obfuscation::valid_flags(crypt)
            {
                continue;
            }
            items.push(Item {
                addr,
                user,
                crypt: crypt & 7,
            });
        }
        c.end()?;
        Ok(items)
    }

    pub fn answer(self, hash: Hash, items: &[Item]) -> Option<(Op, Vec<u8>)> {
        let (op, version, mut data) = match self {
            Self::Legacy(n) => (SX1_RES, n, Vec::new()),
            Self::Modern(n) => (SX2_RES, n, vec![n]),
        };
        data.extend(hash);
        let count_at = data.len();
        data.extend([0; 2]);
        let mut count = 0u16;
        for item in items.iter().take(MAX) {
            let Some(user) = item.user else {
                continue;
            };
            let ip = item.addr.ip().octets();
            let id = if version >= 3 {
                u32::from_be_bytes(ip)
            } else {
                u32::from_le_bytes(ip)
            };
            if id < 1 << 24 {
                continue;
            }
            data.extend(id.to_le_bytes());
            data.extend(item.addr.port().to_le_bytes());
            data.extend([0; 6]);
            if version >= 2 {
                data.extend(user);
            }
            if version >= 4 {
                data.push(item.crypt);
            }
            count += 1;
        }
        data[count_at..count_at + 2].copy_from_slice(&count.to_le_bytes());
        (count != 0).then_some((op, data))
    }
}
