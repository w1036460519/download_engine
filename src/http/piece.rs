//! HTTP Piece 是固定的半开区间。每片只允许一个请求从前往后写，重试以 next 为准。
use crate::{
    Error, Protocol,
    storage::{Evidence, Unit},
};
use serde::{Deserialize, Serialize};
use std::ops::Range;

pub(super) const MIN_PIECE_SIZE: u64 = 1024 * 1024;
pub(super) const MAX_PIECES: usize = 10;
pub(super) const SYNC_BYTES: u64 = 512 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HttpPiece {
    /// 文件内的起点，包含该字节。
    pub start: u64,
    /// 文件内的终点，不含该字节。
    pub end: u64,
    /// 已经刷盘的连续区间为 start..next。
    pub next: u64,
    /// 仅用于本次传输和界面显示。进程重启后从 next 开始。
    #[serde(skip)]
    pub written: u64,
}

impl HttpPiece {
    pub(crate) fn remaining(self) -> Range<u64> {
        self.next..self.end
    }
}

/// 多片共用一份资源版本。只在确认强 ETag 和长度后创建可续传的布局。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct HttpLayout {
    pub evidence: Evidence,
    pub pieces: Vec<HttpPiece>,
}

impl HttpLayout {
    pub(crate) fn new(total: u64, limit: usize, evidence: Evidence) -> Self {
        let count = (total / MIN_PIECE_SIZE).clamp(1, limit.clamp(1, MAX_PIECES) as u64);
        let size = total / count;
        let extra = total % count;
        let pieces = (0..count)
            .map(|i| {
                let start = i * size + i.min(extra);
                let end = start + size + u64::from(i < extra);
                HttpPiece {
                    start,
                    end,
                    next: start,
                    written: start,
                }
            })
            .collect();
        Self { evidence, pieces }
    }

    pub fn length(&self) -> u64 {
        self.pieces.last().map_or(0, |p| p.end)
    }

    // 先验证整个布局再允许读写。进度只能比已落盘的内容更保守。
    pub fn restore(&mut self, length: u64) -> Result<(), Error> {
        if self.pieces.is_empty()
            || self.pieces.len() > MAX_PIECES
            || self.evidence.protocol()? != Protocol::Http
            || self.length() != length
        {
            return Err(Error::InvalidStore);
        }
        let mut offset = 0;
        for piece in &mut self.pieces {
            if piece.start != offset
                || piece.start >= piece.end
                || !(piece.start..=piece.end).contains(&piece.next)
            {
                return Err(Error::InvalidStore);
            }
            piece.written = piece.next;
            offset = piece.end;
        }
        Ok(())
    }

    pub fn units(&self) -> impl Iterator<Item = Unit> + '_ {
        self.pieces
            .iter()
            .filter(|p| p.start < p.next)
            .map(|p| Unit {
                range: p.start..p.next,
                evidence: self.evidence.clone(),
            })
    }

    pub fn complete(&self) -> bool {
        self.pieces.iter().all(|p| p.next == p.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(length: u64, limit: usize) -> HttpLayout {
        HttpLayout::new(
            length,
            limit,
            Evidence::Http {
                representation: "resource".to_owned(),
                strong_etag: "\"v1\"".to_owned(),
            },
        )
    }

    #[test]
    fn fixed_intervals_cover_the_whole_file_without_tiny_tail() {
        let m = MIN_PIECE_SIZE;
        for (length, limit, count) in [
            (1, 10, 1),
            (2 * m - 1, 10, 1),
            (2 * m, 10, 2),
            (5 * m + 3, 10, 5),
            (11 * m + 9, 10, 10),
            (17 * m, 3, 3),
            (u64::MAX, usize::MAX, 10),
        ] {
            let mut layout = layout(length, limit);
            assert_eq!(layout.pieces.len(), count);
            layout.restore(length).unwrap();
            for piece in layout.pieces {
                assert_eq!(piece.written, piece.start);
                assert_eq!(piece.next, piece.start);
                assert!((piece.end - piece.start).abs_diff(length / count as u64) <= 1);
            }
        }
    }

    #[test]
    fn only_synced_offsets_survive_restart_even_if_the_tail_finished_first() {
        let length = 2 * MIN_PIECE_SIZE;
        let mut layout = layout(length, 10);
        layout.pieces[0].written = 42;
        layout.pieces[1].next = length;
        layout.pieces[1].written = length;
        let raw = serde_json::to_string(&layout).unwrap();
        assert!(!raw.contains("written"));
        let mut restored: HttpLayout = serde_json::from_str(&raw).unwrap();
        restored.restore(length).unwrap();
        assert!(!restored.complete());
        assert_eq!(restored.pieces[0].written, 0);
        assert_eq!(restored.pieces[1].written, length);
        assert_eq!(
            restored.units().next().unwrap().range,
            MIN_PIECE_SIZE..length
        );
    }

    #[test]
    fn rejects_overlaps_gaps_and_offsets_outside_a_piece() {
        let length = 2 * MIN_PIECE_SIZE;
        let original = layout(length, 10);
        for (start, next) in [
            (MIN_PIECE_SIZE - 1, MIN_PIECE_SIZE),
            (MIN_PIECE_SIZE + 1, MIN_PIECE_SIZE + 1),
            (MIN_PIECE_SIZE, MIN_PIECE_SIZE - 1),
            (MIN_PIECE_SIZE, length + 1),
        ] {
            let mut bad = original.clone();
            bad.pieces[1].start = start;
            bad.pieces[1].next = next;
            assert_eq!(bad.restore(length), Err(Error::InvalidStore));
        }
    }
}
