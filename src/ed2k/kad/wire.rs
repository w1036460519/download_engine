//! Kad2 UDP 以协议号和操作码开头，无 TCP 长度字段。节点 ID 按四个小端字序列化。
pub(super) mod source;
use super::{Addr, Contact, Id};
use crate::ed2k::{
    Ed2kError::Wire,
    Result, hello,
    wire::{Cursor, unpack_limited},
};
use source::Record;
use std::net::Ipv4Addr;

pub(super) const MAX: usize = 1024;
pub(super) const FIND_VALUE: u8 = 2; // 传统明文地址验证使用的请求类型
pub(super) const STORE: u8 = 4;
pub(super) const FIND: u8 = 11; // KADEMLIA_FIND_NODE
const PLAIN: u8 = 0xe4;
const PACKED: u8 = 0xe5;
const BOOTSTRAP_REQ: u8 = 0x01;
const BOOTSTRAP_RES: u8 = 0x09;
const HELLO_REQ: u8 = 0x11;
const HELLO_RES: u8 = 0x19;
const FIND_REQ: u8 = 0x21;
const FIND_RES: u8 = 0x29;
const PING: u8 = 0x60;
const PONG: u8 = 0x61;

#[derive(Clone, Copy)]
pub(super) enum Request {
    Bootstrap,
    Firewall {
        tcp: u16,
        user: Id,
        options: u8,
        ticket: u32,
    }, // 一次性校验值只放在混淆头
    Sources {
        target: Id,
        receiver: Id,
        size: u64,
    },
    Publish {
        target: Id,
        record: Record,
        generation: u64,
    },
    FindBuddy {
        buddy: Id,
        user: Id,
        port: u16,
    },
    Find {
        target: Id,
        receiver: Id,
        count: u8,
    },
}

pub(super) enum Answer {
    Bootstrap(Contact, Vec<Contact>),
    Found(Id, Vec<Contact>),
    Sources(Id, Id, Vec<Record>),
    Published(Id, u8),
    Buddy {
        buddy: Id,
        user: Id,
        port: u16,
        options: u8,
    },
    Observed(Ipv4Addr),
}

pub(super) enum Packet {
    Reply(Answer),
    Request(Request),
    Query { target: Id, start: u16, size: u64 },
    Offer { target: Id, record: Record },
    Hello,
    Ping,
    TcpAck, // 对方根据本机声明的 Kad 版本选择 UDP 或 TCP 确认
    UdpCheck { error: u8, port: u16 },
}

impl Request {
    pub fn encode(self) -> Vec<u8> {
        match self {
            Self::Sources { target, size, .. } => source::search(target, size),
            Self::FindBuddy { buddy, user, port } => {
                let mut bytes = vec![PLAIN, 0x51];
                put_id(&mut bytes, buddy);
                put_id(&mut bytes, user);
                bytes.extend(port.to_le_bytes());
                bytes
            }
            Self::Publish { target, record, .. } => source::publish(target, record),
            Self::Firewall {
                tcp, user, options, ..
            } => {
                let mut out = vec![PLAIN, 0x53];
                out.extend(tcp.to_le_bytes());
                put_id(&mut out, user);
                out.push(options);
                out
            }
            Self::Bootstrap => vec![PLAIN, BOOTSTRAP_REQ],
            Self::Find {
                target,
                receiver,
                count,
            } => {
                let mut out = vec![PLAIN, FIND_REQ, count];
                put_id(&mut out, target);
                put_id(&mut out, receiver);
                out
            }
        }
    }

    pub fn matches(self, answer: &Answer) -> bool {
        match (self, answer) {
            (
                Self::Sources {
                    target, receiver, ..
                },
                Answer::Sources(node, key, _),
            ) => target == *key && receiver == *node,
            (Self::Publish { target, .. }, Answer::Published(key, _)) => target == *key,
            (Self::Firewall { .. }, Answer::Observed(ip)) => {
                !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()
            }
            (
                Self::FindBuddy { buddy, .. },
                Answer::Buddy {
                    buddy: returned, ..
                },
            ) => buddy == *returned,
            (Self::Bootstrap, Answer::Bootstrap(..)) => true,
            (Self::Find { target, count, .. }, Answer::Found(id, list)) => {
                *id == target && list.len() <= usize::from(count)
            }
            _ => false,
        }
    }
}

pub(super) fn id(c: &mut Cursor<'_>) -> Result<Id> {
    let mut bytes = [0; 16];
    for word in bytes.as_chunks_mut::<4>().0 {
        word.copy_from_slice(&c.word()?.to_be_bytes());
    }
    Ok(bytes)
}

pub(super) fn put_id(out: &mut Vec<u8>, id: Id) {
    for word in id.as_chunks::<4>().0 {
        out.extend(u32::from_be_bytes(*word).to_le_bytes());
    }
}

// 先核对整张表的边界。无效条目在筛选候选时跳过，截断或尾随数据使整包无效。
fn contacts(c: &mut Cursor<'_>, count: usize, max: usize) -> Result<Vec<Contact>> {
    if count > max || c.0.len() != count * 25 {
        return Err(Wire);
    }
    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        let id = id(c)?;
        let ip = Ipv4Addr::from(c.word()?);
        nodes.push(Contact {
            id,
            address: Addr::new(ip, c.short()?),
            tcp_port: c.short()?,
            version: c.byte()?,
        });
    }
    Ok(nodes)
}

pub(super) fn decode(bytes: &[u8], from: Addr) -> Result<Packet> {
    let limit = if bytes.get(1) == Some(&source::FOUND) {
        source::MAX_BYTES
    } else {
        MAX
    };
    if !(2..=limit).contains(&bytes.len()) {
        return Err(Wire);
    }
    let expanded;
    let mut c = match bytes[0] {
        PLAIN => Cursor(&bytes[2..]),
        PACKED => {
            expanded = unpack_limited(&bytes[2..], limit - 2)?;
            Cursor(&expanded)
        }
        _ => return Err(Wire),
    };
    let packet = match bytes[1] {
        0x5a => Packet::Reply(Answer::Buddy {
            buddy: id(&mut c)?,
            user: id(&mut c)?,
            port: c.short()?,
            options: if c.0.is_empty() { 0 } else { c.byte()? },
        }),
        0x58 => Packet::Reply(Answer::Observed(Ipv4Addr::from(c.word()?))),
        0x59 => Packet::TcpAck,
        0x62 => Packet::UdpCheck {
            error: c.byte()?,
            port: c.short()?,
        },
        BOOTSTRAP_REQ => Packet::Request(Request::Bootstrap),
        BOOTSTRAP_RES => {
            let sender = Contact {
                id: id(&mut c)?,
                address: from,
                tcp_port: c.short()?,
                version: c.byte()?,
            };
            let count = usize::from(c.short()?);
            Packet::Reply(Answer::Bootstrap(sender, contacts(&mut c, count, 20)?))
        }
        FIND_REQ => {
            let count = c.byte()? & 0x1f;
            if count == 0 {
                return Err(Wire);
            }
            Packet::Request(Request::Find {
                count,
                target: id(&mut c)?,
                receiver: id(&mut c)?,
            })
        }
        FIND_RES => {
            let target = id(&mut c)?;
            let count = usize::from(c.byte()?);
            Packet::Reply(Answer::Found(target, contacts(&mut c, count, 31)?))
        }
        source::SEARCH => Packet::Query {
            target: id(&mut c)?,
            start: c.short()? & 0x7fff,
            size: c.offset(true)?,
        },
        source::PUBLISH => Packet::Offer {
            target: id(&mut c)?,
            record: source::read(&mut c, Some(from))?.ok_or(Wire)?,
        },
        source::FOUND => Packet::Reply(Answer::Sources(
            id(&mut c)?,
            id(&mut c)?,
            source::results(&mut c)?,
        )),
        source::ACK => {
            let target = id(&mut c)?;
            let load = c.byte()?;
            if load > 100 {
                return Err(Wire);
            }
            if !c.0.is_empty() {
                c.byte()?;
            } // 加密扩展的 ACK 选项在明文路径不触发额外报文
            Packet::Reply(Answer::Published(target, load))
        }
        HELLO_REQ => {
            if id(&mut c)? == [0; 16] || c.short()? == 0 || c.byte()? < 2 {
                return Err(Wire);
            }
            let count = c.byte()?;
            if count > 16 {
                return Err(Wire);
            }
            // 不允许标签覆盖源端口，也不把入站自报信息直接写入路由表。
            for _ in 0..count {
                hello::tag(&mut c)?;
            }
            Packet::Hello
        }
        PING => Packet::Ping,
        _ => return Err(Wire),
    };
    c.end()?;
    Ok(packet)
}

fn identity(op: u8, local: Contact) -> Vec<u8> {
    let mut out = vec![PLAIN, op];
    put_id(&mut out, local.id);
    out.extend(local.tcp_port.to_le_bytes());
    out.push(local.version);
    out
}

pub(super) fn hello(local: Contact) -> Vec<u8> {
    let mut out = identity(HELLO_RES, local);
    out.push(0);
    out
}

pub(super) fn pong(from: Addr) -> Vec<u8> {
    let mut out = vec![PLAIN, PONG];
    out.extend(from.port().to_le_bytes());
    out
}

pub(super) fn answer(local: Contact, request: Request, nodes: &[Contact]) -> Vec<u8> {
    let mut out = match request {
        Request::FindBuddy { .. }
        | Request::Firewall { .. }
        | Request::Sources { .. }
        | Request::Publish { .. } => {
            unreachable!()
        }
        Request::Bootstrap => {
            let mut out = identity(BOOTSTRAP_RES, local);
            out.extend((nodes.len() as u16).to_le_bytes());
            out
        }
        Request::Find { target, .. } => {
            let mut out = vec![PLAIN, FIND_RES];
            put_id(&mut out, target);
            out.push(nodes.len() as u8);
            out
        }
    };
    for node in nodes {
        put_id(&mut out, node.id);
        out.extend(u32::from(*node.address.ip()).to_le_bytes());
        out.extend(node.address.port().to_le_bytes());
        out.extend(node.tcp_port.to_le_bytes());
        out.push(node.version);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ed2k::Ed2kError;

    fn parse(bytes: &[u8]) -> Result<Packet> {
        decode(bytes, "127.0.0.1:4000".parse().unwrap())
    }

    #[test]
    fn packed_responses_require_one_complete_stream_with_bounded_expansion() {
        // Python zlib.compress(bytes(range(16)) + b'\0')，不依赖引擎的序列化或压缩实现。
        let mut response = vec![
            0xe5, 0x29, 120, 156, 99, 96, 100, 98, 102, 97, 101, 99, 231, 224, 228, 226, 230, 225,
            229, 227, 103, 0, 0, 3, 49, 0, 121,
        ];
        let Packet::Reply(Answer::Found(id, nodes)) = parse(&response).unwrap() else {
            panic!()
        };
        assert_eq!(id, [3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12]);
        assert!(nodes.is_empty());
        response.push(0);
        assert!(matches!(parse(&response), Err(Ed2kError::Compression)));
        response.truncate(response.len() - 2);
        assert!(matches!(parse(&response), Err(Ed2kError::Compression)));
        // 1023 个零，超出允许展开长度一个字节。
        assert!(matches!(
            parse(&[
                0xe5, 0x29, 120, 156, 99, 96, 24, 5, 163, 96, 20, 140, 80, 0, 0, 3, 255, 0, 1
            ]),
            Err(Ed2kError::Compression)
        ));
    }

    #[test]
    fn count_lengths_opcodes_and_tag_boundaries_are_strict() {
        for bytes in [
            &[0xe4, 0x60, 0][..],
            &[0xe4, 0x61, 1, 1],
            &[0xe4, 0x01, 1],
            &[0xe3, 0x01],
            &[0xe4; MAX + 1],
        ] {
            assert!(parse(bytes).is_err());
        }
        let mut find = [1; 35];
        find[..3].copy_from_slice(&[0xe4, 0x21, 0xe0]);
        assert!(parse(&find).is_err());
        find[2] |= 1;
        assert!(matches!(
            parse(&find),
            Ok(Packet::Request(Request::Find { count: 1, .. }))
        ));
        for n in 0..find.len() {
            assert!(parse(&find[..n]).is_err());
        }
        let mut hello = vec![0xe4, 0x11];
        hello.extend([1; 16]);
        hello.extend([1, 2, 5, 1]);
        assert!(parse(&hello).is_err());
        hello.extend([0x09, 1, 0, 0xfc, 1]);
        assert!(matches!(parse(&hello), Ok(Packet::Hello)));
        let mut list = vec![0xe4, 0x09];
        list.extend([1; 19]);
        list.extend(21u16.to_le_bytes());
        list.extend([0; 21 * 25]);
        assert!(parse(&list).is_err());
        list[21] = 20;
        assert!(parse(&list).is_err());
        list.truncate(23 + 20 * 25);
        assert!(parse(&list).is_ok());
    }
}
