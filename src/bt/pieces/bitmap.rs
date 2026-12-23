//! 每片用三个位记录选择、占用和校验状态，与 Peer 的网络位图一样按高位优先排列。
use crate::bt::wire::Bits;
use std::ops::Range;

const WIDTH: usize = u64::BITS as usize;

/// 只为写完过 Block 的片分配。位号是片内实际的请求序号，短块也占一个位。
#[derive(Default)]
pub(super) struct BlockMap {
    words: Vec<u64>,
    pub(super) has_plain: bool, // 继承明文块后不能把整片计作仅通过 MSE 下载。
}

impl BlockMap {
    pub(super) fn is_empty(&self) -> bool {
        self.words.is_empty()
    }

    pub(super) fn contains(&self, index: usize) -> bool {
        self.words
            .get(index / WIDTH)
            .is_some_and(|word| word & (1 << (index % WIDTH)) != 0)
    }

    pub(super) fn insert(&mut self, index: usize, plain: bool) {
        let word = index / WIDTH;
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        self.words[word] |= 1 << (index % WIDTH);
        self.has_plain |= plain;
    }

    /// 换 Peer 后，前几轮写入的有效块都变成下一轮的继承块。
    pub(super) fn merge(&mut self, other: Self) {
        if self.words.len() < other.words.len() {
            self.words.resize(other.words.len(), 0);
        }
        for (word, old) in self.words.iter_mut().zip(other.words) {
            *word |= old;
        }
        self.has_plain |= other.has_plain;
    }
}

pub(super) struct PieceMap {
    len: usize,              // 真实片数，不含末字补齐的空位
    wanted: Box<[u64]>,      // 与已选文件相交的片，下载完成后仍然保留
    downloading: Box<[u64]>, // 已被某个 Peer 领取，连接中断时归还
    verified: Box<[u64]>,    // 整片已通过校验并提交
}

impl PieceMap {
    pub(super) fn new(len: usize) -> Self {
        let empty = || vec![0; len.div_ceil(WIDTH)].into_boxed_slice();
        Self {
            len,
            wanted: empty(),
            downloading: empty(),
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

    pub(super) fn claim(&mut self, index: usize) {
        debug_assert!(self.is_wanted(index) && !self.is_verified(index));
        self.downloading[index / WIDTH] |= Self::bit(index);
    }

    /// 成功提交后也会走析构归还，只清除占用位，保留校验结果。
    pub(super) fn release(&mut self, index: usize) {
        self.downloading[index / WIDTH] &= !Self::bit(index);
    }

    /// 新下载和断点恢复共用。只有首次置位才需要扣减剩余片数和字节数。
    pub(super) fn verify(&mut self, index: usize) -> bool {
        self.release(index);
        let bit = Self::bit(index);
        let word = &mut self.verified[index / WIDTH];
        let fresh = *word & bit == 0;
        *word |= bit;
        fresh
    }

    /// 从游标开始按片号递增查找，走到末尾再从第 0 片继续。每个字最多读取一次。
    pub(super) fn next(&self, remote: &Bits, cursor: usize) -> Option<usize> {
        let cursor = if cursor < self.len { cursor } else { 0 };
        let first = cursor / WIDTH;
        let mut before = 0;
        for i in (first..self.wanted.len()).chain(0..first) {
            let missing = self.wanted[i] & !(self.downloading[i] | self.verified[i]);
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
            if available != 0 {
                return Some(i * WIDTH + available.leading_zeros() as usize);
            }
        }
        (before != 0).then(|| first * WIDTH + before.leading_zeros() as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_blocks_merge_across_word_boundaries() {
        let mut earlier = BlockMap::default();
        earlier.insert(63, true);
        earlier.insert(129, false);
        let mut recent = BlockMap::default();
        recent.insert(0, false);
        recent.insert(64, false);
        recent.merge(earlier);
        assert!(recent.has_plain);
        for slot in 0..=192 {
            assert_eq!(recent.contains(slot), matches!(slot, 0 | 63 | 64 | 129));
        }
    }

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
        map.claim(64);
        assert_eq!(map.next(&remote, 0), None);
        map.release(64);
        assert_eq!(map.next(&remote, 0), Some(64));
        map.claim(64);
        assert!(map.verify(64));
        assert_eq!(map.downloading[1], 0);
        map.release(64);
        assert!(!map.verify(64));
        assert!(map.is_verified(64));
        assert!(!map.is_verified(usize::MAX));
        assert_eq!(map.next(&remote, 0), None);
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
                match i % 7 {
                    1 => map.claim(i),
                    3 => assert!(map.verify(i)),
                    _ => {}
                }
            }
            for cursor in 0..=len {
                let expected = (cursor..len)
                    .chain(0..cursor)
                    .find(|i| i % 3 != 1 && i % 5 != 2 && !matches!(i % 7, 1 | 3));
                assert_eq!(
                    map.next(&remote, cursor),
                    expected,
                    "len={len} cursor={cursor}"
                );
            }
        }
    }
}
