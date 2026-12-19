//! Server 和 Peer 共用外层帧格式，操作码空间和压缩后的协议含义各自独立。
use super::{
    Catalog, Endpoint, PeerCrypt, Publication, Session, Settings, Statistics, catalog::Offer,
    tracking::Source,
};
use crate::{
    Bandwidth, Direction,
    ed2k::{
        Ed2kError::{ServerRejected, Wire},
        Hash, LEGACY_MAX, Result, hello,
        wire::{BASE, CONTROL_MAX, Cursor, PACKED, packet, unpack},
    },
    network::ServerAttempt,
};
use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU32,
};
use tokio::io::{AsyncRead, AsyncReadExt};

const LOGIN: u8 = 0x01;
const REJECT: u8 = 0x05;
const OFFER_FILES: u8 = 0x15;
const DISCONNECT: u8 = 0x18;
const CALLBACK_REQUEST: u8 = 0x1c;
const CALLBACK_REQUESTED: u8 = 0x35;
const STATUS: u8 = 0x34;
const MESSAGE: u8 = 0x38;
const ID_CHANGE: u8 = 0x40;
const GET_SOURCES: u8 = 0x19;
const FOUND_SOURCES: u8 = 0x42;
const GET_SOURCES_OBFU: u8 = 0x23;
const FOUND_SOURCES_OBFU: u8 = 0x44;

pub(super) struct Record {
    id: u32,
    port: u16,
    user: Option<Hash>,
    options: Option<u8>,
}

pub(super) enum Event {
    Sources(Hash, Vec<Record>),
    Assigned(NonZeroU32, u32),
    Statistics(Statistics),
    Callback(SocketAddrV4, Option<Hash>, Option<u8>),
    Reject,
    Ignore,
}

pub(super) fn login(settings: &Settings, crypt: PeerCrypt) -> Vec<u8> {
    const ZLIB: u32 = 0x01;
    const UNICODE: u32 = 0x10;
    let mut body = Vec::with_capacity(64);
    hello::identity(&mut body, settings.user_hash, 0, settings.port.get(), 3);
    // CT_SERVER_FLAGS 描述本机 Peer 的能力，与本次 Server 连接是否混淆无关。
    let flags = ZLIB | UNICODE | 0x100 | (u32::from(crypt.flags()) << 9);
    hello::number(&mut body, 0x20, flags);
    packet((BASE, LOGIN), &body, 0)
}

pub(super) fn keep_alive() -> Vec<u8> {
    packet((BASE, OFFER_FILES), &0u32.to_le_bytes(), 0)
}

// 只预读定长帧头，在取得收包预算后才分配和接收载荷。忽略的消息也收费。
pub(super) async fn receive(
    link: &ServerAttempt<'_>,
    socket: &mut (impl AsyncRead + Unpin),
    bw: &Bandwidth,
    protocol: u8,
) -> Result<Event> {
    if !matches!(protocol, BASE | PACKED) {
        return Err(Wire);
    }
    let n = socket.read_u32_le().await?.checked_sub(1).ok_or(Wire)? as usize;
    if n > CONTROL_MAX {
        return Err(Wire);
    }
    let opcode = socket.read_u8().await?;
    bw.control_message(Direction::Download, n + 6, &link.cancel, || Ok(()))
        .await?;
    let mut data = vec![0; n];
    socket.read_exact(&mut data).await?;
    if protocol == PACKED {
        data = unpack(&data)?;
    }
    decode(opcode, &data)
}

fn decode(opcode: u8, data: &[u8]) -> Result<Event> {
    let mut c = Cursor(data);
    match opcode {
        FOUND_SOURCES | FOUND_SOURCES_OBFU => {
            let hash = c.fixed()?;
            let count = usize::from(c.byte()?);
            let mut list = Vec::with_capacity(count);
            for _ in 0..count {
                let id = c.word()?;
                let port = c.short()?;
                let (user, options) = if opcode == FOUND_SOURCES_OBFU {
                    let flags = c.byte()?;
                    // eMule 和 aMule 实际使用 bit 7，不能按旧注释用 bit 3 判断后续长度。
                    let user = if flags & 0x80 != 0 {
                        Some(c.fixed()?)
                    } else {
                        None
                    };
                    if !crate::ed2k::obfuscation::valid_flags(flags) {
                        return Err(Wire);
                    }
                    (user, Some(flags & 7))
                } else {
                    (None, None)
                };
                list.push(Record {
                    id,
                    port,
                    user,
                    options,
                });
            }
            // 登录未声明 IPv6，不能根据 0xffffffff 猜测后面还有 16 字节。
            c.end()?;
            Ok(Event::Sources(hash, list))
        }
        ID_CHANGE => {
            let id = NonZeroU32::new(c.word()?).ok_or(ServerRejected)?;
            let flags = if c.0.is_empty() { 0 } else { c.word()? };
            // 地址、端口和后续扩展均不改变已批准的目标。
            Ok(Event::Assigned(id, flags))
        }
        STATUS => Ok(Event::Statistics(Statistics {
            users: c.word()?,
            files: c.word()?,
        })),
        MESSAGE => {
            // 长度字段为零是合法空行。文本不可用作动态主机名或命令。
            c.string()?;
            c.end()?;
            Ok(Event::Ignore)
        }
        CALLBACK_REQUESTED if matches!(data.len(), 6 | 23) => {
            let addr = SocketAddrV4::new(c.fixed::<4>()?.into(), c.short()?);
            let (user, options) = if data.len() == 23 {
                let options = c.byte()?;
                let user = c.fixed()?;
                if !crate::ed2k::obfuscation::valid_flags(options) || user == [0; 16] {
                    return Ok(Event::Ignore);
                }
                (Some(user), Some(options))
            } else {
                (None, None)
            };
            Ok(Event::Callback(addr, user, options))
        }
        REJECT => Ok(Event::Reject),
        DISCONNECT => Err(io::Error::from(io::ErrorKind::ConnectionAborted).into()),
        // 无关联编号的 0x36 失败通知、畸形回调、服务器列表和未知扩展均不改变授权。
        _ => Ok(Event::Ignore),
    }
}

impl Session {
    pub(super) fn supports(&self, size: u64) -> bool {
        size <= LEGACY_MAX || self.flags & 0x100 != 0
    }

    pub(super) fn candidates(&self, catalog: &Catalog, list: Vec<Record>) -> Vec<Source> {
        let mut peers: Vec<Option<Source>> = Vec::with_capacity(list.len());
        let mut positions = HashMap::new();
        for Record {
            id,
            port,
            user,
            options,
        } in list
        {
            if id == 0
                || port == 0
                || id == self.id.get() && (self.low_id() || port == catalog.port.get())
                || user.is_some_and(|u| u == [0; 16] || u == catalog.user)
            {
                continue;
            }
            let endpoint = if id < 1 << 24 {
                Endpoint::LowId {
                    server: self.server,
                    id,
                    port,
                }
            } else {
                let addr = SocketAddrV4::new(Ipv4Addr::from(id.to_le_bytes()), port);
                if addr == self.server || addr == self.remote || !crate::ed2k::sources::valid(addr)
                {
                    continue;
                }
                Endpoint::Direct(addr)
            };
            let source = Source {
                endpoint,
                user,
                options,
            };
            // 同服回调只按 Low ID 寻址，端口不同也不能产生两份授权。
            let key = (id, if id < 1 << 24 { 0 } else { port });
            let (pos, known_user) = positions.entry(key).or_insert((peers.len(), user));
            let Some(slot) = peers.get_mut(*pos) else {
                peers.push(Some(source));
                continue;
            };
            let Some(old) = slot else { continue };
            // 有冲突则整组丢弃。保留见过的用户仅为检查冲突，不拼接到另一条记录上。
            if old.endpoint != endpoint || known_user.zip(user).is_some_and(|(a, b)| a != b) {
                *slot = None;
                continue;
            }
            *known_user = known_user.or(user);
            if source.priority() > old.priority() {
                *old = source;
            }
        }
        peers.into_iter().flatten().collect()
    }
}

impl Source {
    fn priority(&self) -> (bool, bool, u8) {
        let flags = self.options.unwrap_or(0);
        (flags & 4 != 0, self.user.is_some(), flags)
    }
}

pub(super) fn callback(id: u32) -> Vec<u8> {
    packet((BASE, CALLBACK_REQUEST), &id.to_le_bytes(), 0)
}

pub(super) fn query(hash: Hash, size: u64, session: Session, crypt: PeerCrypt) -> Vec<u8> {
    let mut body = hash.to_vec();
    if size > LEGACY_MAX {
        body.extend(0u32.to_le_bytes());
        body.extend(size.to_le_bytes());
    } else {
        body.extend((size as u32).to_le_bytes());
    }
    let opcode = if session.flags & 0x400 != 0 && crypt != PeerCrypt::Disabled {
        GET_SOURCES_OBFU
    } else {
        GET_SOURCES
    };
    packet((BASE, opcode), &body, 0)
}

// 传统数字标签供新旧服务器读取。大文件发布用高低两个标签，查源则用零哨兵和完整长度。
pub(super) fn record(session: Session, port: u16, hash: Hash, size: u64, offer: &Offer) -> Vec<u8> {
    let mut body = hash.to_vec();
    if session.flags & 1 != 0 {
        body.extend(
            [if offer.kind == Publication::Complete {
                0xfb
            } else {
                0xfc
            }; 6],
        );
    } else if session.low_id() {
        body.extend([0; 6]);
    } else {
        body.extend(session.id.get().to_le_bytes());
        body.extend(port.to_le_bytes());
    }
    let large = size > LEGACY_MAX;
    body.extend((2 + u32::from(large)).to_le_bytes());
    body.extend([2, 1, 0, 1]);
    // 旧服务器未声明 Unicode 时使用 ASCII 替代无法表示的字符，保留扩展名。
    let name = if session.flags & 0x10 != 0 {
        offer.name.as_bytes().to_vec()
    } else {
        offer
            .name
            .chars()
            .map(|c| if c.is_ascii() { c as u8 } else { b'_' })
            .collect()
    };
    body.extend((name.len() as u16).to_le_bytes());
    body.extend(name);
    hello::number(&mut body, 2, size as u32);
    if large {
        hello::number(&mut body, 0x3a, (size >> 32) as u32);
    }
    body
}

pub(super) fn publish(count: usize, data: &[u8]) -> Vec<u8> {
    let mut body = (count as u32).to_le_bytes().to_vec();
    body.extend(data);
    packet((BASE, OFFER_FILES), &body, 0)
}
