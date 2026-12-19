//! ED2K 帧长包含操作码，不包含协议号与长度字段。先验证边界，数据帧只预读固定头。
use super::{
    BLOCK_SIZE,
    Ed2kError::{Compression, Wire},
    Result,
};
use crate::network::direct::Writer;
use crate::{Bandwidth, Direction::Download};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;
use zlib_rs::{Inflate, InflateFlush, Status};

pub(super) type Op = (u8, u8);
pub(super) const BASE: u8 = 0xe3;
const EXT: u8 = 0xc5;
pub(super) const PACKED: u8 = 0xd4;
pub(super) const HELLO: Op = (BASE, 1);
pub(super) const ANSWER: Op = (BASE, 0x4c);
pub(super) const INFO: Op = (EXT, 1);
pub(super) const INFO_ANSWER: Op = (EXT, 2);
pub(super) const SEND: Op = (BASE, 0x46);
pub(super) const REQUEST: Op = (BASE, 0x47);
pub(super) const NO_FILE: Op = (BASE, 0x48);
pub(super) const END: Op = (BASE, 0x49);
pub(super) const STATE_REQ: Op = (BASE, 0x4f);
pub(super) const STATE: Op = (BASE, 0x50);
pub(super) const HASH_REQ: Op = (BASE, 0x51);
pub(super) const HASHES: Op = (BASE, 0x52);
pub(super) const START: Op = (BASE, 0x54);
pub(super) const ACCEPT: Op = (BASE, 0x55);
pub(super) const CANCEL: Op = (BASE, 0x56);
pub(super) const OUT: Op = (BASE, 0x57);
pub(super) const NAME_REQ: Op = (BASE, 0x58);
pub(super) const NAME: Op = (BASE, 0x59);
pub(super) const RANK: Op = (BASE, 0x5c);
pub(super) const ZPART: Op = (EXT, 0x40);
pub(super) const RANK_EXT: Op = (EXT, 0x60);
pub(super) const SX1_REQ: Op = (EXT, 0x81);
pub(super) const SX1_RES: Op = (EXT, 0x82);
pub(super) const SX2_REQ: Op = (EXT, 0x83);
pub(super) const SX2_RES: Op = (EXT, 0x84);
pub(super) const PUBLIC_KEY: Op = (EXT, 0x85);
pub(super) const SIGNATURE: Op = (EXT, 0x86);
pub(super) const SEC_IDENT: Op = (EXT, 0x87);
pub(super) const ZPART64: Op = (EXT, 0xa1);
pub(super) const SEND64: Op = (EXT, 0xa2);
pub(super) const REQUEST64: Op = (EXT, 0xa3);
pub(super) const CONTROL_MAX: usize = 64 * 1024;
const MAX_FRAME: usize = 1024 * 1024;

pub(super) struct Cursor<'a>(pub &'a [u8]);
impl<'a> Cursor<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).ok_or(Wire)?;
        self.0 = b;
        Ok(a)
    }
    pub fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| Wire)
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn short(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.fixed()?))
    }
    pub fn word(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.fixed()?))
    }
    pub fn offset(&mut self, wide: bool) -> Result<u64> {
        if wide {
            Ok(u64::from_le_bytes(self.fixed()?))
        } else {
            Ok(self.word()?.into())
        }
    }
    pub fn string(&mut self) -> Result<&'a [u8]> {
        let n = self.short()?;
        self.take(n.into())
    }
    pub fn end(self) -> Result<()> {
        if self.0.is_empty() { Ok(()) } else { Err(Wire) }
    }
}

pub(super) struct Frame {
    pub op: Op,
    pub data: Vec<u8>,
    pub body: usize,
}
impl Frame {
    pub fn file(&self, hash: [u8; 16]) -> Result<Cursor<'_>> {
        let mut c = Cursor(&self.data);
        if c.fixed::<16>()? != hash {
            return Err(Wire);
        }
        Ok(c)
    }
}

pub(super) async fn read<R: AsyncRead + Unpin>(
    input: &mut R,
    bw: &Bandwidth,
) -> Result<Option<Frame>> {
    let mut header = [0; 6];
    if input.read(&mut header[..1]).await? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut header[1..]).await?;
    let mut c = Cursor(&header);
    let protocol = c.byte()?;
    if !matches!(protocol, BASE | EXT | PACKED) {
        return Err(Wire);
    }
    let n = c.word()?.checked_sub(1).ok_or(Wire)? as usize;
    let op = (if protocol == PACKED { EXT } else { protocol }, c.byte()?);
    let fixed = match op {
        SEND | ZPART => Some(24),
        SEND64 => Some(32),
        ZPART64 => Some(28),
        _ => None,
    };
    let len = if let Some(head) = fixed {
        if n <= head || n - head > BLOCK_SIZE + 1024 || protocol == PACKED {
            return Err(Wire);
        }
        head
    } else {
        if n > if op == HASHES { MAX_FRAME } else { CONTROL_MAX } {
            return Err(Wire);
        }
        n
    };
    bw.control_message(Download, len + 6, &CancellationToken::new(), || Ok(()))
        .await?;
    let mut data = vec![0; len];
    input.read_exact(&mut data).await?;
    if protocol == PACKED {
        data = unpack(&data)?;
    }
    Ok(Some(Frame {
        op,
        data,
        body: n - len,
    }))
}

// 只接受完整的单条 zlib 流。压缩控制帧和解压结果各自受大小限制。
pub(super) fn unpack(data: &[u8]) -> Result<Vec<u8>> {
    unpack_limited(data, CONTROL_MAX)
}

pub(super) fn unpack_limited(data: &[u8], limit: usize) -> Result<Vec<u8>> {
    let mut decoded = vec![0; limit];
    let mut z = Inflate::new(true, 15);
    let status = z
        .decompress(data, &mut decoded, InflateFlush::Finish)
        .map_err(|_| Compression)?;
    if status != Status::StreamEnd || z.total_in() != data.len() as u64 {
        return Err(Compression);
    }
    decoded.truncate(z.total_out() as usize);
    Ok(decoded)
}

pub(super) fn packet(op: Op, data: &[u8], body: usize) -> Vec<u8> {
    let mut frame = Vec::with_capacity(data.len() + 6);
    frame.push(op.0);
    frame.extend(((data.len() + 1 + body) as u32).to_le_bytes());
    frame.push(op.1);
    frame.extend(data);
    frame
}
pub(super) async fn send(
    stream: &mut super::obfuscation::Socket,
    bw: &Bandwidth,
    op: Op,
    data: &[u8],
) -> Result<()> {
    stream.send(bw, &mut packet(op, data, 0), 0).await
}

pub(super) async fn message(writer: &Writer, op: Op, data: &[u8]) -> Result<()> {
    writer.control(&packet(op, data, 0), None).await
}
