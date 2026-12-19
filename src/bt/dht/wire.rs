//! BEP 5 的四种 KRPC 消息。仅接受有界的 IPv4 数据报和完整字典，不执行通用键值存储操作。
use super::{Addr, Contact, Id};
use crate::bt::bencode::{self, Value};
use std::net::Ipv4Addr;

pub(super) const MAX_PACKET: usize = 1024;
const MAX_TOKEN: usize = 128;
const MAX_TID: usize = 16;

#[derive(Clone, Debug)]
pub(super) enum Method {
    Ping,
    Find(Id),
    Get(Id),
    Announce {
        target: Id,
        port: u16,
        token: Vec<u8>,
    },
    Unknown,
}

#[derive(Debug)]
pub(super) struct Answer {
    pub id: Id,                      // 回答方声明的节点标识
    pub nodes: Option<Vec<Contact>>, // 对方介绍的节点必须再验证
    pub values: Option<Vec<Addr>>,   // 下载来源与 DHT 节点严格分开
    pub token: Option<Vec<u8>>,      // 只向原地址回送
}

pub(super) enum Packet {
    Query {
        id: Id,
        method: Method,
        read_only: bool,
    },
    Reply(Answer),
    Error,
}

fn id(dict: &Value<'_>, name: &[u8]) -> Option<Id> {
    dict.get(name)?.bytes().ok()?.try_into().ok()
}
fn address(raw: &[u8]) -> Option<Addr> {
    let [a, b, c, d, h, l] = *raw else {
        return None;
    };
    Some(Addr::new(
        Ipv4Addr::new(a, b, c, d),
        u16::from_be_bytes([h, l]),
    ))
}
fn token(dict: &Value<'_>) -> Option<Vec<u8>> {
    let bytes = dict.get(b"token")?.bytes().ok()?;
    (1..=MAX_TOKEN)
        .contains(&bytes.len())
        .then(|| bytes.to_vec())
}

fn parse_answer(r: &Value<'_>) -> Option<Answer> {
    let mut reply = Answer {
        id: id(r, b"id")?,
        nodes: None,
        values: None,
        token: None,
    };
    if let Some(field) = r.get(b"nodes") {
        let data = field.bytes().ok()?;
        if !data.len().is_multiple_of(26) {
            return None;
        }
        let mut nodes = Vec::new();
        for chunk in data.as_chunks::<26>().0 {
            nodes.push(Contact {
                id: chunk[..20].try_into().ok()?,
                addr: address(&chunk[20..])?,
            });
        }
        reply.nodes = Some(nodes);
    }
    if let Some(field) = r.get(b"values") {
        let mut peers = Vec::new();
        for item in field.list().ok()? {
            let raw = item.bytes().ok()?;
            if raw.len() == 18 {
                continue;
            }
            peers.push(address(raw)?);
        }
        reply.values = Some(peers);
    }
    if r.get(b"token").is_some() {
        reply.token = Some(token(r)?);
    }
    Some(reply)
}

pub(super) fn parse(raw: &[u8], source_port: u16) -> Option<(&[u8], Packet)> {
    if raw.len() > MAX_PACKET {
        return None;
    }
    let (d, tail) = bencode::dictionary_prefix(raw, 192).ok()?;
    let tid = d.get(b"t")?.bytes().ok()?;
    if !tail.is_empty() || !(1..=MAX_TID).contains(&tid.len()) {
        return None;
    }
    let message = match d.get(b"y")?.bytes().ok()? {
        b"q" => {
            let a = d.get(b"a")?;
            let method = match d.get(b"q")?.bytes().ok()? {
                b"ping" => Method::Ping,
                b"find_node" => Method::Find(id(a, b"target")?),
                b"get_peers" => Method::Get(id(a, b"info_hash")?),
                b"announce_peer" => {
                    let implied = a
                        .get(b"implied_port")
                        .map(Value::number)
                        .transpose()
                        .ok()?
                        .unwrap_or(0);
                    let port = if implied != 0 {
                        source_port
                    } else {
                        u16::try_from(a.get(b"port")?.number().ok()?).ok()?
                    };
                    if port == 0 {
                        return None;
                    }
                    Method::Announce {
                        target: id(a, b"info_hash")?,
                        port,
                        token: token(a)?,
                    }
                }
                _ => Method::Unknown,
            };
            let read_only = d
                .get(b"ro")
                .map(Value::number)
                .transpose()
                .ok()?
                .unwrap_or(0)
                != 0;
            Packet::Query {
                id: id(a, b"id")?,
                method,
                read_only,
            }
        }
        b"r" => Packet::Reply(parse_answer(d.get(b"r")?)?),
        b"e" => {
            let [code, reason] = d.get(b"e")?.list().ok()? else {
                return None;
            };
            code.number().ok()?;
            reason.bytes().ok()?;
            Packet::Error
        }
        _ => return None,
    };
    Some((tid, message))
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend(format!("{}:", value.len()).as_bytes());
    out.extend(value);
}

fn finish(mut out: Vec<u8>, tid: &[u8], kind: u8) -> Vec<u8> {
    out.extend(b"1:t");
    bytes(&mut out, tid);
    out.extend(b"1:y1:");
    out.extend([kind, b'e']);
    out
}

pub(super) fn query(local: Id, tid: &[u8], method: &Method) -> Vec<u8> {
    let mut out = b"d1:ad2:id20:".to_vec();
    out.extend(local);
    let name: &[u8] = match method {
        Method::Ping => b"ping",
        Method::Find(target) => {
            out.extend(b"6:target20:");
            out.extend(target);
            b"find_node"
        }
        Method::Get(target) => {
            out.extend(b"9:info_hash20:");
            out.extend(target);
            b"get_peers"
        }
        Method::Announce {
            target,
            port,
            token,
        } => {
            out.extend(b"9:info_hash20:");
            out.extend(target);
            out.extend(format!("4:porti{port}e5:token").as_bytes());
            bytes(&mut out, token);
            b"announce_peer"
        }
        Method::Unknown => return Vec::new(),
    };
    out.extend(b"e1:q");
    bytes(&mut out, name);
    finish(out, tid, b'q')
}

fn compact(addr: Addr) -> [u8; 6] {
    let [a, b, c, d] = addr.ip().octets();
    let [h, l] = addr.port().to_be_bytes();
    [a, b, c, d, h, l]
}

impl Answer {
    pub fn encode(self, tid: &[u8]) -> Vec<u8> {
        let mut out = b"d1:rd2:id20:".to_vec();
        out.extend(self.id);
        if let Some(nodes) = self.nodes {
            out.extend(format!("5:nodes{}:", nodes.len() * 26).as_bytes());
            for node in nodes {
                out.extend(node.id);
                out.extend(compact(node.addr));
            }
        }
        if let Some(token) = self.token {
            out.extend(b"5:token");
            bytes(&mut out, &token);
        }
        if let Some(values) = self.values {
            out.extend(b"6:valuesl");
            for addr in values {
                bytes(&mut out, &compact(addr));
            }
            out.push(b'e');
        }
        out.push(b'e');
        finish(out, tid, b'r')
    }
}

pub(super) fn error(tid: &[u8], unsupported: bool) -> Vec<u8> {
    let raw: &[u8] = if unsupported {
        b"d1:eli204e14:Method unknowne"
    } else {
        b"d1:eli203e13:Invalid tokene"
    };
    finish(raw.to_vec(), tid, b'e')
}
