//! 新式 Hello 的能力位和旧式 MuleInfo 分开校验。按本次 TCP 策略通告混淆选项，身份核对独立执行。
use super::obfuscation::Socket;
use super::{
    Config, Ed2kError, Result,
    server::{Endpoint, Session},
    wire::{self, Cursor, Frame},
};
use crate::Bandwidth;
use std::net::SocketAddrV4;

/// 文件会话可选能力。Kad 探测没有后续文件会话，保持空集。
#[derive(Default, Clone, Copy)]
pub(super) struct Features {
    sx: bool,
    ident: bool,
}

impl Features {
    pub fn files(task: &super::Task, config: Config, sx: bool) -> Self {
        Self {
            sx,
            ident: task.h.ed2k.ident.enabled(config),
        }
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct Capabilities {
    pub ident: bool, // 双方在本条连接均声明 SecureIdent v1
    pub client_id: u32,
    pub server: Option<SocketAddrV4>,
    pub callback: bool,  // 已经通过同服匹配的入站回连，临时对端地址不能用来重拨
    pub user: [u8; 16],  // 握手实际用户，不能作为已认证身份
    pub sx1: u8,         // 传统来源交换布局
    pub sx2: bool,       // 独立的 SX2 请求和应答
    pub crypt: u8,       // 仅转述对方声明的连接选项
    pub udp_port: u16,   // Peer UDP 端口，与 Kad 的高 16 位分开
    pub udp_version: u8, // UDP 重询的线格式版本
    pub compression: bool,
    pub large: bool,
    pub extended: u8,
    pub mule: bool,
    pub tcp_port: u16,   // 对方握手声明的 TCP 端口
    pub kad_port: u16,   // UDP 入站探测的预期发送端口
    pub kad_version: u8, // 验证协商的防火墙检查能力
}
pub(super) fn number(out: &mut Vec<u8>, tag: u8, n: u32) {
    out.extend([3, 1, 0, tag]);
    out.extend(n.to_le_bytes());
}
// Server 登录和 Peer 握手使用同一份身份、名称与协议版本。新连接不沿用旧服务器的 ID。
pub(super) fn identity(out: &mut Vec<u8>, user: [u8; 16], id: u32, port: u16, tags: u32) {
    out.extend(user);
    out.extend(id.to_le_bytes());
    out.extend(port.to_le_bytes());
    out.extend(tags.to_le_bytes());
    let name = b"Download Kernel";
    out.extend([2, 1, 0, 1]);
    out.extend((name.len() as u16).to_le_bytes());
    out.extend(name);
    number(out, 0x11, 0x3c);
}
pub(super) fn hello(
    config: Config,
    answer: bool,
    kad: Option<(u16, u8)>,
    features: Features,
    session: Option<Session>,
) -> Vec<u8> {
    let Features { sx, ident } = features;
    let mut out = Vec::new();
    if !answer {
        out.push(16)
    }
    identity(
        &mut out,
        config.user_hash,
        session.map_or(0, |s| s.id.get()),
        config.port.get(),
        5 + u32::from(kad.is_some()),
    );
    if let Some((udp, _)) = kad {
        number(&mut out, 0xf9, u32::from(udp) << 16);
    }
    number(&mut out, 0xfb, 1 << 10);
    number(
        &mut out,
        0xfa,
        (1 << 28)
            | (u32::from(config.compression) << 20)
            | (u32::from(ident) << 16)
            | (if sx { 3 << 12 } else { 0 })
            | 4,
    );
    number(
        &mut out,
        0xfe,
        (u32::from(sx) << 10)
            | (u32::from(config.crypt.flags()) << 7)
            | (1 << 4)
            | u32::from(kad.map_or(0, |(_, v)| v)),
    );
    if let Some(s) = session {
        out.extend(s.server.ip().octets());
        out.extend(s.server.port().to_le_bytes());
    } else {
        out.extend([0; 6]);
    }
    out
}

pub(super) fn tag(c: &mut Cursor<'_>) -> Result<(u8, Option<u32>)> {
    let kind = c.byte()?;
    let name = if kind & 0x80 != 0 {
        c.byte()?
    } else {
        let k = c.string()?;
        if k.len() == 1 { k[0] } else { 0 }
    };
    let n = match kind & 0x7f {
        1 => {
            c.take(16)?;
            None
        }
        2 => {
            c.string()?;
            None
        }
        3 => Some(c.word()?),
        4 => {
            c.take(4)?;
            None
        }
        5 | 9 => Some(c.byte()?.into()),
        7 => {
            let n = c.word()?;
            c.take(n as usize)?;
            None
        }
        8 => Some(c.short()?.into()),
        10 => {
            let n = c.byte()?;
            c.take(n as usize)?;
            None
        }
        11 => {
            c.take(8)?;
            None
        }
        n @ 0x11..=0x20 => {
            c.take((n - 0x10) as usize)?;
            None
        }
        _ => return Err(Ed2kError::Handshake),
    };
    Ok((name, n))
}

fn tags(c: &mut Cursor<'_>, info: bool, caps: &mut Capabilities) -> Result<()> {
    let count = c.word()?;
    if count > 64 {
        return Err(Ed2kError::Handshake);
    }
    let mut seen = [false; 256];
    for _ in 0..count {
        let (key, val) = tag(c)?;
        if !matches!(
            (info, key),
            (false, 0xf9..=0xfb | 0xfe) | (true, 0x20 | 0x23 | 0x25)
        ) {
            continue;
        }
        if std::mem::replace(&mut seen[key as usize], true) {
            return Err(Ed2kError::Handshake);
        }
        let value = val.ok_or(Ed2kError::Handshake)?;
        match key {
            0xfa => {
                caps.ident = value & (1 << 16) != 0;
                caps.compression = (value >> 20) & 15 != 0;
                caps.extended = ((value >> 8) & 15) as u8;
                caps.sx1 = ((value >> 12) & 15) as u8;
                caps.udp_version = ((value >> 24) & 15) as u8;
            }
            0xf9 => {
                caps.kad_port = (value >> 16) as u16;
                caps.udp_port = value as u16;
            }
            0xfe => {
                caps.large = value & 16 != 0;
                caps.kad_version = (value & 15) as u8;
                caps.sx2 = value & (1 << 10) != 0;
                caps.crypt = ((value >> 7) & 7) as u8;
            }
            0xfb => caps.mule = true,
            0x20 => caps.compression = value != 0,
            0x23 => caps.sx1 = u8::try_from(value).unwrap_or(0),
            0x25 => caps.extended = value.min(2) as u8,
            _ => unreachable!(),
        }
    }
    Ok(())
}

pub(super) fn info(
    frame: &Frame,
    caps: &mut Capabilities,
    config: Config,
    sx: bool,
) -> Result<Vec<u8>> {
    let mut c = Cursor(&frame.data);
    c.byte()?;
    if c.byte()? != 1 {
        return Err(Ed2kError::Handshake);
    }
    tags(&mut c, true, caps)?;
    c.end()?;
    caps.mule = true;
    caps.compression &= config.compression;
    let mut answer = vec![1, 1, 1 + u8::from(sx), 0, 0, 0];
    if sx {
        number(&mut answer, 0x23, 3);
    }
    number(&mut answer, 0x20, u32::from(config.compression));
    Ok(answer)
}

fn parse(data: &[u8], config: Config, incoming: bool) -> Result<Capabilities> {
    let mut c = Cursor(data);
    if incoming && c.byte()? != 16 {
        return Err(Ed2kError::Handshake);
    }
    let user = c.fixed::<16>()?;
    if user == [0; 16]
        || user == config.user_hash
        || config.expected_user.is_some_and(|h| h != user)
    {
        return Err(Ed2kError::Handshake);
    }
    let mut caps = Capabilities {
        user,
        client_id: c.word()?,
        tcp_port: c.short()?,
        ..Default::default()
    };
    tags(&mut c, false, &mut caps)?;
    let address = SocketAddrV4::new(c.fixed::<4>()?.into(), c.short()?);
    if address.port() != 0 && !address.ip().is_unspecified() {
        caps.server = Some(address);
    }
    c.end()?;
    caps.compression &= config.compression;
    Ok(caps)
}

pub(super) async fn exchange(
    socket: &mut Socket,
    bw: &Bandwidth,
    config: Config,
    incoming: bool,
    kad: Option<(u16, u8)>,
    features: Features,
) -> Result<Capabilities> {
    if !incoming {
        wire::send(
            socket,
            bw,
            wire::HELLO,
            &hello(config, false, kad, features, None),
        )
        .await?;
    }
    let caps = receive(socket, bw, config, incoming, features).await?;
    if incoming {
        wire::send(
            socket,
            bw,
            wire::ANSWER,
            &hello(config, true, kad, features, None),
        )
        .await?;
    }
    Ok(caps)
}

pub(super) async fn receive(
    socket: &mut Socket,
    bw: &Bandwidth,
    config: Config,
    incoming: bool,
    features: Features,
) -> Result<Capabilities> {
    let frame = wire::read(socket, bw).await?.ok_or(Ed2kError::Handshake)?;
    if frame.op != if incoming { wire::HELLO } else { wire::ANSWER } {
        return Err(Ed2kError::Handshake);
    }
    let mut caps = parse(&frame.data, config, incoming).map_err(|_| Ed2kError::Handshake)?;
    caps.ident &= features.ident;
    if caps.crypt & 4 != 0 && !socket.active() {
        return Err(Ed2kError::Capability);
    }
    Ok(caps)
}

// Low ID 主动回连时带上所属 Server 的当前登录身份。
pub(super) async fn initiate_callback(
    socket: &mut Socket,
    bw: &Bandwidth,
    config: Config,
    session: Session,
    features: Features,
) -> Result<Capabilities> {
    wire::send(
        socket,
        bw,
        wire::HELLO,
        &hello(config, false, None, features, Some(session)),
    )
    .await?;
    receive(socket, bw, config, false, features).await
}

pub(super) enum Callback {
    Server(Session, Endpoint),
    Kad {
        tcp: u16,
        local_udp: u16,
        version: u8,
    },
}

// 用户哈希只核对预期值。答复前重新检查授权，避免慢速 Hello 跨过撤权边界。
pub(super) async fn accept_callback(
    pending: &mut super::inbound::Pending,
    bw: &Bandwidth,
    config: Config,
    expected: Callback,
    features: Features,
    authorize: impl Fn() -> Result<()>,
) -> Result<Capabilities> {
    let socket = &mut pending.socket;
    let mut caps = if let Some(caps) = pending.caps.take() {
        // 共享监听器已读过 Hello，回调的身份和混淆要求仍需单独核对。
        if config.expected_user.is_some_and(|user| user != caps.user)
            || (config.crypt == super::PeerCrypt::Required && !socket.active())
        {
            return Err(Ed2kError::Handshake);
        }
        caps
    } else {
        socket.accept(bw, config).await?;
        authorize()?;
        receive(socket, bw, config, true, features).await?
    };
    let (session, kad) = match expected {
        Callback::Server(session, Endpoint::LowId { server, id, port })
            if caps.client_id == id && caps.server == Some(server) && caps.tcp_port == port =>
        {
            (Some(session), None)
        }
        Callback::Kad {
            tcp,
            local_udp,
            version,
        } if caps.tcp_port == tcp && config.expected_user == Some(caps.user) => {
            (None, Some((local_udp, version)))
        }
        _ => return Err(Ed2kError::Handshake),
    };
    authorize()?;
    caps.callback = true;
    wire::send(
        socket,
        bw,
        wire::ANSWER,
        &hello(config, true, kad, features, session),
    )
    .await?;
    Ok(caps)
}
