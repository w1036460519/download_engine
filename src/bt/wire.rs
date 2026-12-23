//! BEP 3 与 BEP 52 帧边界。长度前缀通过固定白名单后才读字段，piece 正文直接进入获准的窗口。
use super::{
    BLOCK, BtError, Result, Swarm, Torrent,
    merkle::Hash,
    proof::{self, Query},
};
use crate::{Bandwidth, Direction::Download};
use std::ops::Range;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub index: u32,
    pub begin: u32,
    pub length: u32,
}
impl Block {
    pub fn from_range(meta: &Torrent, index: u32, range: &Range<u64>) -> Self {
        Self {
            index,
            begin: (range.start - u64::from(index) * u64::from(meta.size)) as u32,
            length: (range.end - range.start) as u32,
        }
    }
    pub fn range(self, meta: &Torrent) -> Result<Range<u64>> {
        self.checked(meta.span(self.index)?)
    }
    pub fn upload_range(self, meta: &Torrent, swarm: Swarm) -> Result<Range<u64>> {
        match swarm {
            Swarm::V1 => self.checked(meta.v1_span(self.index)?),
            Swarm::V2 => self.range(meta),
        }
    }
    fn checked(self, span: Range<u64>) -> Result<Range<u64>> {
        let start = span.start + u64::from(self.begin);
        let end = start + u64::from(self.length);
        if self.length == 0 || self.length as usize > BLOCK || end > span.end {
            return Err(BtError::Wire);
        }
        Ok(start..end)
    }
    pub fn header(self, kind: u8) -> Vec<u8> {
        let mut buf = Vec::with_capacity(17);
        let n = if kind == 7 { 9 + self.length } else { 13 };
        buf.extend(n.to_be_bytes());
        buf.push(kind);
        buf.extend(self.index.to_be_bytes());
        buf.extend(self.begin.to_be_bytes());
        if kind != 7 {
            buf.extend(self.length.to_be_bytes());
        }
        buf
    }
}

/// 直接按位图帧布局分配，发送大位图时无需再复制一次正文。
pub(super) struct Bits(Vec<u8>);
impl Bits {
    const HEADER: usize = 5;

    pub fn new(n: usize) -> Self {
        let bytes = n.div_ceil(8);
        let mut data = vec![0; Self::HEADER + bytes];
        data[..4].copy_from_slice(&(1 + bytes as u32).to_be_bytes());
        data[4] = 5;
        Self(data)
    }
    pub fn set(&mut self, i: u32) {
        self.0[Self::HEADER + i as usize / 8] |= 0x80 >> (i % 8);
    }
    pub fn clear(&mut self, i: u32) {
        self.0[Self::HEADER + i as usize / 8] &= !(0x80 >> (i % 8));
    }
    /// 按 64 片读取一个字。网络位图的首片在最高位，末字不足 8 字节时低位补零。
    pub(super) fn word(&self, index: usize) -> u64 {
        let (words, tail) = self.0[Self::HEADER..].as_chunks::<8>();
        if let Some(&bytes) = words.get(index) {
            return u64::from_be_bytes(bytes);
        }
        if index != words.len() {
            return 0;
        }
        tail.iter().enumerate().fold(0, |word, (i, &byte)| {
            word | (u64::from(byte) << (56 - 8 * i))
        })
    }
    pub fn frame(self) -> Vec<u8> {
        self.0
    }
}
pub(super) fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(5 + payload.len());
    data.extend((1 + payload.len() as u32).to_be_bytes());
    data.push(kind);
    data.extend(payload);
    data
}

pub(super) enum Event {
    Eof,
    Extended(u8, Vec<u8>),
    KeepAlive,
    Choke(bool),
    Interested(bool),
    Have(u32),
    Bitfield(Bits),
    Request(Block),
    Piece(Block),
    Cancel(Block),
    Reject(Block),
    HashRequest(Query),
    HashResponse(Query, Option<Vec<Hash>>),
}

pub(super) struct Reader {
    pub swarm: Swarm, // 只允许当前连接已协商的帧类型和区间
    pub input: super::mse::Input,
    pub budget: Bandwidth,
    pub first: bool,
}
impl Reader {
    async fn admit(&self, n: usize) -> Result<()> {
        self.budget
            .control_message(Download, n, &CancellationToken::new(), || Ok(()))
            .await?;
        Ok(())
    }

    /// 只用于已撤销请求的迟到正文。保持解密游标同步，限定缓冲并计入控制预算。
    pub async fn discard(&mut self, mut remaining: usize) -> Result<()> {
        let mut scratch = [0u8; 1024];
        while remaining > 0 {
            let n = remaining.min(scratch.len());
            self.admit(n).await?;
            self.input.read_exact(&mut scratch[..n]).await?;
            remaining -= n;
        }
        Ok(())
    }

    pub async fn read(&mut self, meta: &Torrent) -> Result<Event> {
        self.next(Some(meta)).await
    }

    pub async fn next(&mut self, meta: Option<&Torrent>) -> Result<Event> {
        let mut prefix = [0; 4];
        if self.input.read(&mut prefix[..1]).await? == 0 {
            return Ok(Event::Eof);
        }
        self.input.read_exact(&mut prefix[1..]).await?;
        let n = u32::from_be_bytes(prefix);
        if n == 0 {
            self.admit(4).await?;
            return Ok(Event::KeepAlive);
        }
        let kind = self.input.read_u8().await?;
        if kind == 20 {
            if !(2..=super::extension::MAX_MESSAGE + 2).contains(&(n as usize)) {
                return Err(BtError::Wire);
            }
            self.admit(n as usize + 4).await?;
            let id = self.input.read_u8().await?;
            let mut body = vec![0; n as usize - 2];
            self.input.read_exact(&mut body).await?;
            return Ok(Event::Extended(id, body));
        }
        let first = std::mem::take(&mut self.first);
        let pieces = meta.map(|m| m.hashes.len());
        match kind {
            0..=3 if n == 1 => {
                self.admit(5).await?;
                if kind < 2 {
                    Ok(Event::Choke(kind == 0))
                } else {
                    Ok(Event::Interested(kind == 2))
                }
            }
            4 if n == 5 => {
                self.admit(9).await?;
                let index = self.input.read_u32().await?;
                if let Some(meta) = meta {
                    meta.span(index)?;
                }
                Ok(Event::Have(index))
            }
            5 if first
                && pieces.map_or(n as usize <= 1 + super::v2::MAX_PIECES / 8, |count| {
                    n as usize == 1 + count.div_ceil(8)
                }) =>
            {
                let pieces = pieces.unwrap_or((n as usize - 1) * 8);
                let mut bits = Bits::new(pieces);
                // 长度已按片数校验，磁链拿到元数据前也受最大片数限制。
                // 帧头已读，仍需计入首帧预算。每段获准后才读该段剩余正文。
                let mut frame = self.budget.control_frame(Download, bits.0.len());
                while let Some(range) = frame.next().await? {
                    if range.end > Bits::HEADER {
                        let start = range.start.max(Bits::HEADER);
                        self.input.read_exact(&mut bits.0[start..range.end]).await?;
                    }
                }
                let used = pieces % 8;
                if used != 0 && bits.0.last().is_some_and(|v| *v & (0xff >> used) != 0) {
                    return Err(BtError::Wire);
                }
                Ok(Event::Bitfield(bits))
            }
            21..=23 if self.swarm == Swarm::V2 => {
                let payload = (n as usize)
                    .checked_sub(1 + proof::HEADER)
                    .ok_or(BtError::Wire)?;
                if (kind == 22
                    && (!payload.is_multiple_of(32)
                        || !(2..=proof::MAX_HASHES).contains(&(payload / 32))))
                    || (kind != 22 && payload != 0)
                {
                    return Err(BtError::Wire);
                }
                self.admit(n as usize + 4).await?;
                let mut header = [0; proof::HEADER];
                self.input.read_exact(&mut header).await?;
                let query = Query::decode(header);
                match kind {
                    21 => Ok(Event::HashRequest(query)),
                    23 => Ok(Event::HashResponse(query, None)),
                    _ => {
                        let mut nodes = vec![[0; 32]; payload / 32];
                        self.input.read_exact(nodes.as_flattened_mut()).await?;
                        Ok(Event::HashResponse(query, Some(nodes)))
                    }
                }
            }
            6..=8 | 16
                if (kind == 7 && (10..=9 + BLOCK as u32).contains(&n))
                    || (kind != 7 && n == 13 && (kind != 16 || self.swarm == Swarm::V2)) =>
            {
                self.admit(if kind == 7 { 13 } else { 17 }).await?;
                let meta = meta.ok_or(BtError::Wire)?;
                let block = Block {
                    index: self.input.read_u32().await?,
                    begin: self.input.read_u32().await?,
                    length: if kind == 7 {
                        n - 9
                    } else {
                        self.input.read_u32().await?
                    },
                };
                if matches!(kind, 6 | 8) {
                    block.upload_range(meta, self.swarm)?;
                } else {
                    block.range(meta)?;
                }
                Ok(match kind {
                    6 => Event::Request(block),
                    7 => Event::Piece(block),
                    16 => Event::Reject(block),
                    _ => Event::Cancel(block),
                })
            }
            _ => Err(BtError::Wire),
        }
    }
}
