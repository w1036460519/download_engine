//! Kad2 客户端 UDP 混淆。仅用于协议互操作，校验值用于确认往返，不提供对端身份认证。
use super::{Addr, Contact, Ed2kError, Id, Result, wire};
use md5::{Digest, Md5};
use rc4::{KeyInit, Rc4, StreamCipher};
use std::{collections::HashMap, io, net::Ipv4Addr, sync::Mutex, time::Duration};
use tokio::time::Instant;
use zeroize::Zeroizing;

const MAGIC: [u8; 4] = 0x395f2ec1_u32.to_le_bytes();
const RESERVED: [u8; 6] = [0xc5, 0xe5, 0xe4, 0xa3, 0xb2, 0xd4];
pub(super) const MAX_OVERHEAD: usize = 16 + 15;
const KEY_TTL: Duration = Duration::from_secs(30 * 60);
const KEY_LIMIT: usize = 1280;

#[derive(Clone, Copy, Default)]
pub(super) enum Stamp {
    #[default]
    Plain,
    Initial(u32),  // 首次使用节点 ID，尚无本机签发的接收方校验值
    Verified(u32), // 已回显本机签发的校验值，携带对端签发的返回值
    Probe(u32),    // 仅可交给本轮可达性探测，不得写入常规缓存
}
impl Stamp {
    pub fn reply(self) -> Option<u32> {
        match self {
            Self::Initial(k) | Self::Verified(k) => Some(k),
            _ => None,
        }
    }
}

struct Cached {
    id: Id,         // 节点变更后不继承同地址的校验值
    key: u32,       // 仅供发回原端点的 Kad 报文使用
    until: Instant, // 使用单调时间限制缓存寿命
}

pub(super) struct Codec {
    local: Id,                           // 未知返回值时使用的本机 Kad ID
    secret: Zeroizing<[u8; 4]>,          // 端口换代即失效，不写入配置和日志
    peers: Mutex<HashMap<Addr, Cached>>, // 按实际 UDP 端点隔离
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut out = [0; N];
    getrandom::fill(&mut out).map_err(|_| io::ErrorKind::Other)?;
    Ok(out)
}

pub(super) fn ticket() -> Result<u32> {
    loop {
        let key = u32::from_le_bytes(random()?);
        if !matches!(key, 0 | u32::MAX) {
            return Ok(key);
        }
    }
}

// ID 与 Kad 报文一致，每个 32 位字分别小端。此处 RC4 从头开始，每个数据报独立初始化。
fn cipher(id: Option<Id>, key: u32, salt: &[u8]) -> io::Result<Rc4> {
    let mut md = Md5::new();
    if let Some(id) = id {
        for word in id.as_chunks::<4>().0 {
            md.update(u32::from_be_bytes(*word).to_le_bytes());
        }
    } else {
        md.update(key.to_le_bytes());
    }
    md.update(salt);
    let secret = Zeroizing::new(<[u8; 16]>::from(md.finalize()));
    Rc4::new_from_slice(secret.as_ref()).map_err(|_| io::ErrorKind::InvalidInput.into())
}

fn wrap(payload: &[u8], id: Option<Id>, receiver: u32, sender: u32) -> io::Result<Vec<u8>> {
    let marker = loop {
        let byte = random::<1>()?[0] & 0xfc | if id.is_some() { 0 } else { 2 };
        if !RESERVED.contains(&byte) {
            break byte;
        }
    };
    let salt = random::<2>()?;
    let mut out = Vec::with_capacity(16 + payload.len());
    out.push(marker);
    out.extend(salt);
    out.extend(MAGIC);
    out.push(0);
    out.extend(receiver.to_le_bytes());
    out.extend(sender.to_le_bytes());
    out.extend(payload);
    cipher(id, receiver, &salt)?.apply_keystream(&mut out[3..]);
    Ok(out)
}

impl Codec {
    pub fn new(local: Id) -> Result<Self> {
        Ok(Self {
            local,
            secret: Zeroizing::new(ticket()?.to_le_bytes()),
            peers: Mutex::default(),
        })
    }
    fn verify_key(&self, ip: Ipv4Addr) -> u32 {
        // 客户端套接字使用 IPv4 的原始四个字节，和 Kad 联系人列表的地址表示不同。
        let bytes = Md5::new()
            .chain_update(ip.octets())
            .chain_update(*self.secret)
            .finalize();
        bytes
            .as_slice()
            .as_chunks::<4>()
            .0
            .iter()
            .fold(0, |a, b| a ^ u32::from_le_bytes(*b))
            % 0xffff_fffe
            + 1
    }
    pub fn cached(&self, peer: Contact) -> Option<u32> {
        self.peers
            .lock()
            .unwrap()
            .get(&peer.address)
            .filter(|p| p.id == peer.id && p.until > Instant::now())
            .map(|p| p.key)
    }
    pub fn protected(&self, addr: Addr) -> bool {
        self.return_key(addr).is_some()
    }
    fn return_key(&self, addr: Addr) -> Option<u32> {
        self.peers
            .lock()
            .unwrap()
            .get(&addr)
            .filter(|p| p.until > Instant::now())
            .map(|p| p.key)
    }

    pub fn remember(&self, peer: Contact, key: u32) {
        let now = Instant::now();
        let mut peers = self.peers.lock().unwrap();
        if peers.len() >= KEY_LIMIT && !peers.contains_key(&peer.address) {
            peers.retain(|_, p| p.until > now);
            if peers.len() >= KEY_LIMIT {
                return;
            }
        }
        peers.insert(
            peer.address,
            Cached {
                id: peer.id,
                key,
                until: now + KEY_TTL,
            },
        );
    }

    pub fn request(
        &self,
        addr: Addr,
        node: Option<Contact>,
        reply: Stamp,
        request: wire::Request,
    ) -> Result<(Vec<u8>, bool)> {
        let payload = request.encode();
        let sender = self.verify_key(*addr.ip());
        if let Some(key) = reply.reply() {
            return Ok((wrap(&payload, None, key, sender)?, true));
        }
        if let Some(peer) = node
            && peer.version >= 6
        {
            let receiver = self.cached(peer).unwrap_or(0);
            if let wire::Request::Firewall { ticket, .. } = request {
                if receiver == 0 {
                    return Err(Ed2kError::Capability);
                }
                return Ok((wrap(&payload, None, receiver, ticket)?, true));
            }
            return Ok((wrap(&payload, Some(peer.id), receiver, sender)?, true));
        }
        if let Some(key) = self.return_key(addr) {
            if matches!(request, wire::Request::Bootstrap) {
                return Ok((wrap(&payload, None, key, sender)?, true));
            }
            return Err(Ed2kError::Capability);
        }
        Ok((payload, false))
    }

    pub fn reply(&self, addr: Addr, stamp: Stamp, plain: &[u8]) -> io::Result<Vec<u8>> {
        if let Some(key) = stamp.reply() {
            wrap(plain, None, key, self.verify_key(*addr.ip()))
        } else {
            Ok(plain.to_vec())
        }
    }

    // 只按明示的两种 Kad 标记解码。探测票据只在预期的单个源端点和对应操作码上有效。
    pub fn open<'a>(
        &self,
        addr: Addr,
        buf: &'a mut [u8],
        probe: Option<(u32, u8)>,
    ) -> Option<(Stamp, &'a [u8])> {
        if matches!(buf.first(), Some(0xe4 | 0xe5)) {
            return Some((Stamp::Plain, buf));
        }
        if buf.len() < 18 || RESERVED.contains(&buf[0]) || buf[0] & 1 != 0 {
            return None;
        }
        let normal = self.verify_key(*addr.ip());
        let node = (buf[0] & 2 == 0).then_some(self.local);
        for (key, op) in probe.into_iter().chain(std::iter::once((normal, 0))) {
            // 先验证固定头，失败不改写原始数据报。
            let mut rc = cipher(node, key, &buf[1..3]).ok()?;
            let mut head: [u8; 5] = buf[3..8].try_into().ok()?;
            rc.apply_keystream(&mut head);
            if head[..4] != MAGIC || head[4] > 15 {
                continue;
            }
            let pad = usize::from(head[4]);
            if buf.len() < 18 + pad {
                return None;
            }
            let mut rest = [0u8; 23];
            rest[..pad + 8].copy_from_slice(&buf[8..16 + pad]);
            rc.apply_keystream(&mut rest[..pad + 8]);
            let receiver = u32::from_le_bytes(rest[pad..pad + 4].try_into().ok()?);
            let sender = u32::from_le_bytes(rest[pad + 4..pad + 8].try_into().ok()?);
            if receiver != key && !(node.is_some() && receiver == 0 && op == 0) {
                continue;
            }
            let payload = &mut buf[16 + pad..];
            rc.apply_keystream(payload);
            if !matches!(payload[0], 0xe4 | 0xe5) {
                return None;
            }
            let stamp = if op != 0 {
                if payload[1] != op {
                    return None;
                }
                Stamp::Probe(key)
            } else if sender == 0 {
                return None;
            } else if receiver == 0 {
                Stamp::Initial(sender)
            } else {
                Stamp::Verified(sender)
            };
            return Some((stamp, payload));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independently_generated_headers_cover_word_order_padding_and_bounds() {
        // Python hashlib + LibreSSL 独立生成。固定盐 12 34，填充分别为 5 和 15 字节。
        let codec = Codec {
            local: *b"my-kad-test-node",
            secret: Zeroizing::new([1, 2, 3, 4]),
            peers: Mutex::default(),
        };
        let addr = "192.0.2.3:4665".parse::<Addr>().unwrap();
        assert_eq!(codec.verify_key(*addr.ip()), 0x829dd0ec);
        for (initial, sample) in [
            (true, "4012340266bd94f1e2f3b62104f85ce6e05ec5790d223e"),
            (
                false,
                "421234249f684987e5f51aec039abd88909d1427bc786ea8fdef752c37e200d53f",
            ),
        ] {
            let bytes = hex::decode(sample).unwrap();
            for n in 0..bytes.len() {
                assert!(codec.open(addr, &mut bytes[..n].to_vec(), None).is_none());
            }
            let mut valid = bytes.clone();
            let (stamp, payload) = codec.open(addr, &mut valid, None).unwrap();
            assert_eq!(payload, [0xe4, 0x60]);
            assert_eq!(stamp.reply(), Some(0x12345678));
            assert_eq!(initial, matches!(stamp, Stamp::Initial(_)));
            for index in [0, 3, 7, bytes.len() - 10] {
                let mut bad = bytes.clone();
                bad[index] ^= if index == 7 { 0x10 } else { 1 };
                assert!(codec.open(addr, &mut bad, None).is_none());
            }
            if !initial {
                let wrong = "192.0.2.4:4665".parse().unwrap();
                assert!(codec.open(wrong, &mut bytes.clone(), None).is_none());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn verified_key_never_crosses_endpoints_identities_or_generations() {
        let codec = Codec::new([1; 16]).unwrap();
        let peer = Contact {
            id: [2; 16],
            address: "192.0.2.3:4665".parse().unwrap(),
            tcp_port: 4662,
            version: 8,
        };
        codec.remember(peer, 0x12345678);
        assert_eq!(codec.cached(peer), Some(0x12345678));
        assert!(
            codec
                .cached(Contact {
                    id: [3; 16],
                    ..peer
                })
                .is_none()
        );
        assert!(
            codec
                .cached(Contact {
                    address: "192.0.2.3:4672".parse().unwrap(),
                    ..peer
                })
                .is_none()
        );
        assert!(Codec::new([1; 16]).unwrap().cached(peer).is_none());
        let request = wire::Request::Find {
            target: [4; 16],
            receiver: peer.id,
            count: 2,
        };
        let old = Contact { version: 5, ..peer };
        assert!(matches!(
            codec.request(peer.address, Some(old), Stamp::Plain, request),
            Err(Ed2kError::Capability)
        ));
        let (_, protected) = codec
            .request(peer.address, None, Stamp::Plain, wire::Request::Bootstrap)
            .unwrap();
        assert!(protected);
        tokio::time::advance(KEY_TTL).await;
        assert!(codec.cached(peer).is_none());
    }
}
