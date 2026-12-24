//! 每片两个位，分别表示文件选择和已验证进度。占用状态由片的独占锁决定。
use super::{Bits, FileAccess};
use std::{ops::Range, sync::Arc};

const WIDTH: usize = u64::BITS as usize;

pub(super) struct PieceMap {
    pub(super) generation: u64,
    pub(super) files: Arc<[FileAccess]>,
    pub(super) published: Vec<u32>,
    pub(super) remaining: usize,
    pub(super) left: u64,
    len: usize,           // 真实片数，不含末字补齐的空位
    wanted: Box<[u64]>,   // 与已选文件相交的片，下载完成后仍然保留
    verified: Box<[u64]>, // 整片已通过校验并提交
}

impl PieceMap {
    pub(super) fn new(len: usize) -> Self {
        let empty = || vec![0; len.div_ceil(WIDTH)].into_boxed_slice();
        Self {
            generation: 0,
            files: Arc::default(),
            published: Vec::new(),
            remaining: 0,
            left: 0,
            len,
            wanted: empty(),
            verified: empty(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// 合并文件覆盖的半开区间。首尾只改命中的位，两个文件共享的片只计一次。
    pub(super) fn want(&mut self, pieces: Range<usize>) {
        if pieces.is_empty() {
            return;
        }
        assert!(pieces.end <= self.len);
        let first = pieces.start / WIDTH;
        let last = (pieces.end - 1) / WIDTH;
        let from = u64::MAX >> (pieces.start % WIDTH);
        let through = u64::MAX << (WIDTH - 1 - (pieces.end - 1) % WIDTH);
        if first == last {
            self.wanted[first] |= from & through;
        } else {
            self.wanted[first] |= from;
            self.wanted[first + 1..last].fill(u64::MAX);
            self.wanted[last] |= through;
        }
    }

    pub(super) fn wanted_count(&self) -> usize {
        self.wanted
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }

    fn bit(index: usize) -> u64 {
        1 << (WIDTH - 1 - index % WIDTH)
    }

    pub(super) fn is_wanted(&self, index: usize) -> bool {
        index < self.len && self.wanted[index / WIDTH] & Self::bit(index) != 0
    }

    pub(super) fn is_verified(&self, index: usize) -> bool {
        index < self.len && self.verified[index / WIDTH] & Self::bit(index) != 0
    }

    /// 新下载和断点恢复共用。只有首次置位才需要扣减剩余片数和字节数。
    pub(super) fn verify(&mut self, index: usize) -> bool {
        let bit = Self::bit(index);
        let word = &mut self.verified[index / WIDTH];
        let fresh = *word & bit == 0;
        *word |= bit;
        fresh
    }

    /// 从游标开始按片号递增查找，走到末尾再从第 0 片继续。每个字最多读取一次。
    pub(super) fn find(
        &self,
        remote: &Bits,
        cursor: usize,
        mut accept: impl FnMut(usize) -> bool,
    ) -> Option<usize> {
        let cursor = if cursor < self.len { cursor } else { 0 };
        let first = cursor / WIDTH;
        let mut before = 0;
        for i in (first..self.wanted.len()).chain(0..first) {
            let missing = self.wanted[i] & !self.verified[i];
            if missing == 0 {
                continue;
            }
            let mut available = missing & remote.word(i);
            if i == first {
                // 首字被游标分为两段，前半段留到其他字均没有可领片时再使用。
                let mask = u64::MAX >> (cursor % WIDTH);
                before = available & !mask;
                available &= mask;
            }
            while available != 0 {
                let index = i * WIDTH + available.leading_zeros() as usize;
                if accept(index) {
                    return Some(index);
                }
                available &= !Self::bit(index);
            }
        }
        while before != 0 {
            let index = first * WIDTH + before.leading_zeros() as usize;
            if accept(index) {
                return Some(index);
            }
            before &= !Self::bit(index);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_ranges_and_repeated_commits_do_not_double_count() {
        let mut map = PieceMap::new(130);
        map.want(7..129);
        map.want(3..8);
        map.want(64..64);
        assert_eq!(map.len(), 130);
        assert_eq!(map.wanted_count(), 126);
        for i in 0..=130 {
            assert_eq!(map.is_wanted(i), (3..129).contains(&i));
        }
        let mut remote = Bits::new(130);
        remote.set(64);
        assert_eq!(map.find(&remote, 0, |_| false), None);
        assert_eq!(map.find(&remote, 0, |_| true), Some(64));
        assert!(map.verify(64));
        assert!(!map.verify(64));
        assert!(map.is_verified(64));
        assert!(!map.is_verified(usize::MAX));
        assert_eq!(map.find(&remote, 0, |_| true), None);
    }

    #[test]
    fn word_search_matches_piece_order_for_every_tail_and_cursor() {
        // 覆盖空种子、每种不足 8 字节的末字、完整字边界以及同一个字内回绕。
        for len in 0..=130 {
            let mut map = PieceMap::new(len);
            let mut remote = Bits::new(len);
            for i in 0..len {
                if i % 3 != 1 {
                    remote.set(i as u32);
                }
                if i % 5 == 2 {
                    continue;
                }
                map.want(i..i + 1);
                if i % 7 == 3 {
                    assert!(map.verify(i));
                }
            }
            for cursor in 0..=len {
                let expected = (cursor..len)
                    .chain(0..cursor)
                    .find(|i| i % 3 != 1 && i % 5 != 2 && !matches!(i % 7, 1 | 3));
                assert_eq!(
                    map.find(&remote, cursor, |i| i % 7 != 1),
                    expected,
                    "len={len} cursor={cursor}"
                );
            }
        }
    }
}
