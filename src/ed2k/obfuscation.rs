//! eMule TCP Peer 混淆。仅提供协议互通，仍由 Hello 核对用户、文件层校验内容。
//! 协商不预读后续帧，两个方向分别从握手连续推进到正文。
use super::{Config, Ed2kError, Hash, Result};
use crate::{
    Bandwidth, Direction,
    network::direct::{
        Encoder, ReadHalf, WriteHalf, Writer,
        cipher::{Decoder, Input, Output},
    },
};
use md5::{Digest, Md5};
use rc4::{KeyInit, Rc4, StreamCipher};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf},
    net::TcpStream,
};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

pub(super) const SYNC: [u8; 4] = 0x835e6fc4_u32.to_le_bytes();
pub(super) const REQUEST: u8 = 34;
pub(super) const RESPONSE: u8 = 203;
pub(super) const RESERVED: [u8; 3] = [0xe3, 0xc5, 0xd4];

/// Peer TCP 的本机策略。每条连接只协商一次，协商失败不会重发明文 Hello。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerCrypt {
    /// 只接受明文，跳过要求混淆的来源。
    Disabled,
    /// 接受两种握手，已知用户并且对方请求混淆时主动使用。
    #[default]
    Supported,
    /// 已知用户且来源支持混淆时主动使用。手动指定用户时也尝试混淆。
    Preferred,
    /// 拒绝明文。主动连接必须事先知道目标用户哈希。
    Required,
}

impl PeerCrypt {
    pub(super) fn flags(self) -> u8 {
        match self {
            Self::Disabled => 0,
            Self::Supported => 1,
            Self::Preferred => 3,
            Self::Required => 7,
        }
    }

    // None 表示手动指定或没有可用的能力字段。不能用地址、Kad ID 或文件哈希代替用户。
    pub(super) fn outbound(self, user: Option<Hash>, options: Option<u8>) -> Result<Option<Hash>> {
        let flags = options.unwrap_or(0);
        let required = self == Self::Required || flags & 4 != 0;
        if required && (self == Self::Disabled || !valid_flags(flags)) {
            return Err(Ed2kError::Capability);
        }
        if let Some(id) = user.filter(|u| *u != [0; 16]) {
            if required
                || self != Self::Disabled && flags & 3 == 3
                || self == Self::Preferred && options.is_none_or(|f| f & 1 != 0)
            {
                return Ok(Some(id));
            }
        } else if required {
            return Err(Ed2kError::Capability);
        }
        Ok(None)
    }
}

// 声明要求混淆时也必须声明支持，不能把损坏的选项解释成普通来源。
pub(super) fn valid_flags(flags: u8) -> bool {
    flags & 4 == 0 || flags & 1 != 0
}

pub(super) fn cipher(user: &[u8], direction: u8, salt: &[u8]) -> Result<Box<Rc4>> {
    let digest = Md5::new()
        .chain_update(user)
        .chain_update([direction])
        .chain_update(salt)
        .finalize();
    let key = Zeroizing::new(<[u8; 16]>::from(digest));
    let mut state = Box::new(Rc4::new_from_slice(key.as_ref()).map_err(|_| Ed2kError::Handshake)?);
    state.apply_keystream(&mut *Zeroizing::new([0; 1024]));
    Ok(state)
}

pub(super) struct Socket {
    tcp: TcpStream,
    rx: Decoder,
    tx: Option<Box<Rc4>>,
}

impl Socket {
    pub fn new(tcp: TcpStream) -> Self {
        Self {
            tcp,
            rx: Decoder::default(),
            tx: None,
        }
    }

    pub fn tcp(&self) -> &TcpStream {
        &self.tcp
    }

    pub fn active(&self) -> bool {
        self.tx.is_some()
    }

    pub fn into_split(self, budget: Bandwidth, idle: Duration) -> (Input, Writer) {
        let (input, output) = self.tcp.into_split();
        let encoder = self
            .tx
            .map(|state| Box::new(Output::new(state)) as Box<dyn Encoder>);
        (
            Input::new(ReadHalf::Tcp(input.into()), self.rx),
            Writer::with_encoder(WriteHalf::Tcp(output.into()), budget, idle, encoder),
        )
    }

    // 仅用于拆分前的完整控制帧。短写继续发送同一密文，取消或失败后整个套接字退出。
    pub fn encode(&mut self, bytes: &mut [u8]) {
        if let Some(tx) = self.tx.as_mut() {
            tx.apply_keystream(bytes);
        }
    }

    pub async fn send(&mut self, bw: &Bandwidth, bytes: &mut [u8], prefix: usize) -> Result<()> {
        bw.control_message(
            Direction::Upload,
            bytes.len(),
            &CancellationToken::new(),
            || Ok(()),
        )
        .await?;
        self.encode(&mut bytes[prefix..]);
        self.tcp.write_all(bytes).await?;
        Ok(())
    }

    fn init(&mut self, user: Hash, salt: &[u8], incoming: bool) -> Result<()> {
        let (rx, tx) = if incoming {
            (REQUEST, RESPONSE)
        } else {
            (RESPONSE, REQUEST)
        };
        self.rx = Decoder::new(cipher(&user, rx, salt)?, None);
        self.tx = Some(cipher(&user, tx, salt)?);
        Ok(())
    }

    async fn receive(&mut self, bw: &Bandwidth, n: usize) -> Result<()> {
        if n != 0 {
            bw.control_message(Direction::Download, n, &CancellationToken::new(), || Ok(()))
                .await?;
        }
        Ok(())
    }

    // 请求中两个方法字节均为零，响应中选定的方法为零。对端可填充 0..=255 字节。
    async fn read_method(&mut self, bw: &Bandwidth, incoming: bool) -> Result<()> {
        let n = if incoming { 7 } else { 6 };
        self.receive(bw, n).await?;
        let mut header = [0; 7];
        self.read_exact(&mut header[..n]).await?;
        if header[..4] != SYNC || header[4..n - 1].iter().any(|&b| b != 0) {
            return Err(Ed2kError::Handshake);
        }
        let pad = usize::from(header[n - 1]);
        self.receive(bw, pad).await?;
        self.read_exact(&mut [0; 255][..pad]).await?;
        Ok(())
    }

    async fn write_method(&mut self, bw: &Bandwidth, prefix: &[u8]) -> Result<()> {
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| Ed2kError::Io(io::ErrorKind::Other))?;
        let n = random[0] & 15;
        let mut bytes = Vec::with_capacity(27);
        bytes.extend(prefix);
        bytes.extend(SYNC);
        if !prefix.is_empty() {
            bytes.push(0);
        }
        bytes.extend([0, n]);
        bytes.extend(&random[1..1 + usize::from(n)]);
        self.send(bw, &mut bytes, prefix.len()).await
    }

    pub async fn initiate(&mut self, bw: &Bandwidth, user: Option<Hash>) -> Result<()> {
        self.tcp.set_nodelay(true)?;
        let Some(user) = user else { return Ok(()) };
        let mut prefix = [0; 5];
        getrandom::fill(&mut prefix).map_err(|_| Ed2kError::Io(io::ErrorKind::Other))?;
        if RESERVED.contains(&prefix[0]) {
            prefix[0] = 1;
        }
        self.init(user, &prefix[1..], false)?;
        self.write_method(bw, &prefix).await?;
        self.read_method(bw, false).await
    }

    pub async fn accept(&mut self, bw: &Bandwidth, cfg: Config) -> Result<()> {
        self.tcp.set_nodelay(true)?;
        let mut marker = [0];
        if self.tcp.peek(&mut marker).await? == 0 {
            return Err(Ed2kError::Handshake);
        }
        if RESERVED.contains(&marker[0]) {
            return if cfg.crypt == PeerCrypt::Required {
                Err(Ed2kError::Capability)
            } else {
                Ok(())
            };
        }
        if cfg.crypt == PeerCrypt::Disabled {
            return Err(Ed2kError::Capability);
        }
        let mut prefix = [0; 5];
        self.receive(bw, prefix.len()).await?;
        self.tcp.read_exact(&mut prefix).await?;
        self.init(cfg.user_hash, &prefix[1..], true)?;
        self.read_method(bw, true).await?;
        self.write_method(bw, &[]).await
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let s = self.get_mut();
        let start = buf.filled().len();
        std::task::ready!(Pin::new(&mut s.tcp).poll_read(cx, buf))?;
        s.rx.apply(&mut buf.filled_mut()[start..]);
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_matches_libressl_3_3_6_after_discarding_exactly_1024_bytes() {
        // 独立工具生成的两个方向固定报文。用户为 00..0f，随机字段 01 23 45 67。
        for (direction, plain, wire) in [
            (REQUEST, "c46f5e83000003aabbcc", "5520a6510e2f51084ca1"),
            (RESPONSE, "c46f5e830000", "ae0d9398c364"),
        ] {
            let mut state = cipher(
                &std::array::from_fn::<_, 16, _>(|i| i as u8),
                direction,
                &[1, 0x23, 0x45, 0x67],
            )
            .unwrap();
            let mut bytes = hex::decode(plain).unwrap();
            for fragment in bytes.chunks_mut(3) {
                state.apply_keystream(fragment);
            }
            assert_eq!(hex::encode(bytes), wire);
        }
    }

    #[test]
    fn only_valid_known_targets_can_request_an_obfuscated_connection() {
        use PeerCrypt::*;
        let id = Some([2; 16]);
        assert_eq!(Disabled.outbound(id, Some(3)), Ok(None));
        assert_eq!(Disabled.outbound(id, Some(7)), Err(Ed2kError::Capability));
        assert_eq!(Supported.outbound(id, Some(1)), Ok(None));
        assert_eq!(Supported.outbound(id, Some(3)), Ok(id));
        assert_eq!(Preferred.outbound(id, Some(1)), Ok(id));
        assert_eq!(Preferred.outbound(id, Some(0)), Ok(None));
        assert_eq!(Preferred.outbound(id, None), Ok(id));
        assert_eq!(Required.outbound(id, None), Ok(id));
        for mode in [Disabled, Supported, Preferred, Required] {
            assert_eq!(mode.outbound(id, Some(4)), Err(Ed2kError::Capability));
            assert_eq!(mode.outbound(None, Some(7)), Err(Ed2kError::Capability));
        }
        assert_eq!(
            Required.outbound(Some([0; 16]), None),
            Err(Ed2kError::Capability)
        );
    }
}
