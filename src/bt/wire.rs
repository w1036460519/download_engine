//! BEP 3、BEP 6 与 BEP 52 帧边界。长度前缀通过固定白名单后才读字段，piece 正文直接进入获准的窗口。
use super::{
    BLOCK, BtError, Result, Torrent,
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
    pub fn range(self, meta: &Torrent) -> Result<Range<u64>> {
        self.checked(meta.span(self.index)?)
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
    pub(super) fn count(&self) -> usize {
        self.0[Self::HEADER..]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum()
    }
    const HEADER: usize = 5;

    pub fn new(n: usize) -> Self {
        let bytes = n.div_ceil(8);
        let mut data = vec![0; Self::HEADER + bytes];
        data[..4].copy_from_slice(&(1 + bytes as u32).to_be_bytes());
        data[4] = 5;
        Self(data)
    }
    pub fn all(n: usize) -> Self {
        let mut bits = Self::new(n);
        bits.0[Self::HEADER..].fill(0xff);
        if n % 8 != 0 {
            *bits.0.last_mut().unwrap() <<= 8 - n % 8;
        }
        bits
    }
    pub fn has(&self, i: u32) -> bool {
        self.0
            .get(Self::HEADER + i as usize / 8)
            .is_some_and(|b| b & (0x80 >> (i % 8)) != 0)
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
    /// 初次收到位图时元数据可能尚未就绪，绑定后再检查长度和末字节填充。
    pub(super) fn fits(&self, pieces: usize) -> bool {
        self.0.len() == Self::HEADER + pieces.div_ceil(8)
            && (pieces % 8 == 0
                || self
                    .0
                    .last()
                    .is_some_and(|v| *v & (0xff >> (pieces % 8)) == 0))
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
    InvalidPrefix([u8; 4]),
    Extended(u8, Vec<u8>),
    KeepAlive,
    Choke(bool),
    Interested(bool),
    Have(u32),
    HaveAll,
    HaveNone,
    AllowedFast(u32),
    Bitfield(Bits),
    Request(Block),
    Piece(Block),
    Cancel(Block),
    Reject(Block),
    HashRequest(Query),
    HashResponse(Query, Option<Vec<Hash>>),
}

pub(super) struct Reader {
    pub tree: bool, // 是否接受文件树证明帧
    pub input: super::mse::Input,
    pub budget: Bandwidth,
    pub first: bool,
    pub fast: bool,
    pub frame_kind: Option<u8>,
    pub skipped: u8, // 相邻两次有效数据交付之间，跨消息类型共用丢弃上限。
}
impl Reader {
    async fn admit(&self, n: usize) -> Result<()> {
        self.budget
            .control_message(Download, n, &CancellationToken::new(), || Ok(()))
            .await?;
        Ok(())
    }

    pub fn skip_invalid(&mut self) -> Result<()> {
        if self.skipped >= 8 {
            return Err(BtError::Wire);
        }
        self.skipped += 1;
        Ok(())
    }

    /// 只排空已知边界的内容。保持解密游标同步，限定缓冲并计入控制预算。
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

    /// 仅在帧头已失步时尝试找回当前请求。保留 13 字节滑窗，不预读候选块正文。
    pub async fn recover_piece(
        &mut self,
        prefix: [u8; 4],
        expected: impl Fn(Block) -> bool,
    ) -> Result<(Block, usize)> {
        const MAX_SKIP: usize = 64;
        self.skip_invalid()?;
        let mut header = [0u8; 13];
        header[..4].copy_from_slice(&prefix);
        self.admit(header.len()).await?;
        self.input.read_exact(&mut header[4..]).await?;
        for skipped in 1..=MAX_SKIP {
            header.copy_within(1.., 0);
            self.admit(1).await?;
            header[12] = self.input.read_u8().await?;
            if header[4] != 7 {
                continue;
            }
            let n = u32::from_be_bytes(header[..4].try_into().unwrap());
            if !(10..=9 + BLOCK as u32).contains(&n) {
                continue;
            }
            let b = Block {
                index: u32::from_be_bytes(header[5..9].try_into().unwrap()),
                begin: u32::from_be_bytes(header[9..13].try_into().unwrap()),
                length: n - 9,
            };
            if expected(b) {
                self.frame_kind = Some(7);
                return Ok((b, skipped));
            }
        }
        Err(BtError::Wire)
    }

    pub async fn read(&mut self, meta: &Torrent, idle: std::time::Duration) -> Result<Event> {
        // 可读通知可能是上一次读留下的，实际收到第一个字节才启动半帧期限。
        let mut first = [0];
        if self.input.read(&mut first).await? == 0 {
            return Ok(Event::Eof);
        }
        tokio::time::timeout(idle, self.decode(Some(meta), Some(first[0])))
            .await
            .map_err(|_| BtError::Timeout)?
    }

    pub async fn metadata(&mut self) -> Result<Event> {
        self.decode(None, None).await
    }

    pub(super) async fn decode(
        &mut self,
        meta: Option<&Torrent>,
        mut first: Option<u8>,
    ) -> Result<Event> {
        // 在原读操作内跳过短控制帧，不能因杂帧重启外层等待时限。
        let (n, kind) = loop {
            let mut prefix = [0; 4];
            if let Some(byte) = first.take() {
                prefix[0] = byte;
            } else if self.input.read(&mut prefix[..1]).await? == 0 {
                return Ok(Event::Eof);
            }
            self.input.read_exact(&mut prefix[1..]).await?;
            let n = u32::from_be_bytes(prefix);
            if n == 0 {
                self.admit(4).await?;
                return Ok(Event::KeepAlive);
            }
            // 超过所有合法消息的长度才允许尝试匹配在途正文，绝不按该长度分配内存。
            if let Some(torrent) = meta {
                let max_frame =
                    (1 + torrent.hashes.len().div_ceil(8)).max(super::extension::MAX_MESSAGE + 2);
                if n as usize > max_frame {
                    self.frame_kind = None;
                    return Ok(Event::InvalidPrefix(prefix));
                }
            }
            let kind = self.input.read_u8().await?;
            self.frame_kind = Some(kind);
            if matches!(kind, 13..=17) && !self.fast && !(kind == 16 && self.tree) {
                return Err(BtError::Wire);
            }
            if matches!(kind, 13 | 17) && n == 5 {
                self.admit(9).await?;
                let index = self.input.read_u32().await?;
                if kind == 13 || meta.is_some_and(|m| index as usize >= m.hashes.len()) {
                    continue;
                }
                return Ok(Event::AllowedFast(index));
            }
            if matches!(kind, 14 | 15) && n == 1 {
                if !std::mem::take(&mut self.first) {
                    return Err(BtError::Wire);
                }
                self.admit(5).await?;
                return Ok(if kind == 14 {
                    Event::HaveAll
                } else {
                    Event::HaveNone
                });
            }
            if kind == 4 && n == 5 {
                self.admit(9).await?;
                let index = self.input.read_u32().await?;
                if meta.is_some_and(|m| index as usize >= m.hashes.len()) {
                    self.skip_invalid()?;
                    continue;
                }
                self.first = false;
                return Ok(Event::Have(index));
            }
            let invalid = match kind {
                0..=3 => n != 1,
                4 => true,
                5..=8 | 16 | 21..=23 => false,
                20 => n == 1,
                _ => true,
            };
            if !invalid {
                break (n, kind);
            }
            if n > 4096 {
                return Err(BtError::Wire);
            }
            self.skip_invalid()?;
            self.admit(5).await?;
            self.discard(n as usize - 1).await?;
        };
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
            5 if first
                && pieces.map_or(
                    n as usize <= 1 + super::file_tree::MAX_PIECES / 8,
                    |count| n as usize == 1 + count.div_ceil(8),
                ) =>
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
            21..=23 if self.tree => {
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
                    || (kind != 7 && n == 13 && (kind != 16 || self.tree || self.fast)) =>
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
                    block.range(meta)?;
                } else if kind == 16 {
                    block.range(meta)?;
                }
                // Piece 仅按已发送请求的片号、偏移、长度精确匹配，未匹配的正文只排空。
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
