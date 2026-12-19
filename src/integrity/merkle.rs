//! BEP 52 叶块与二叉哈希树。文件最后一块按真实长度哈希，缺失的叶子用全零摘要填充。
use super::BLOCK;
use sha2::{Digest, Sha256};

pub(crate) type Hash = [u8; 32];
// 片长由 u32 表达，最大合法的 2 次幂为 2^31。
pub(crate) const MAX_HEIGHT: u32 = 31 - BLOCK.ilog2();

pub(crate) fn parent(left: Hash, right: Hash) -> Hash {
    Sha256::new()
        .chain_update(left)
        .chain_update(right)
        .finalize()
        .into()
}

pub(crate) fn padding(height: u32) -> Hash {
    (0..height).fold([0; 32], |h, _| parent(h, h))
}

// 仅接收已补齐到完整二叉树的一层，原地归约，避免分配整棵树。
pub(crate) fn reduce(nodes: &mut [Hash]) -> Hash {
    debug_assert!(nodes.len().is_power_of_two());
    let mut width = nodes.len();
    while width > 1 {
        width /= 2;
        for i in 0..width {
            nodes[i] = parent(nodes[2 * i], nodes[2 * i + 1]);
        }
    }
    nodes[0]
}

// 片层以上的元数据和按需构造的片内证明共用同一种树。只有根匹配才可缓存。
#[derive(Debug)]
pub(crate) struct Layers {
    pub root: Hash,       // 已核对的信任根
    pub height: u32,      // 相对传入节点的树高
    rows: Vec<Vec<Hash>>, // 自底向上，末层只有根节点
}

impl Layers {
    pub fn verified(nodes: Vec<Hash>, root: Hash) -> Option<Self> {
        if !nodes.len().is_power_of_two() {
            return None;
        }
        let height = nodes.len().ilog2();
        let mut rows = vec![nodes];
        for _ in 0..height {
            let parents = rows
                .last()?
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| parent(pair[0], pair[1]))
                .collect();
            rows.push(parents);
        }
        if rows.last()?.as_slice() != [root] {
            return None;
        }
        Some(Self { root, height, rows })
    }

    pub fn node(&self, level: u32, index: u32) -> Option<Hash> {
        self.rows.get(level as usize)?.get(index as usize).copied()
    }
}

#[derive(Default)]
pub(crate) struct Leaves {
    digest: Sha256,    // 当前未满的 16 KiB 叶块
    used: usize,       // 本叶块已处理字节
    hashes: Vec<Hash>, // 仅保留单片的摘要
}

impl Leaves {
    pub(crate) fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let n = bytes.len().min(BLOCK - self.used);
            self.digest.update(&bytes[..n]);
            self.used += n;
            bytes = &bytes[n..];
            if self.used == BLOCK {
                self.hashes.push(self.digest.finalize_reset().into());
                self.used = 0;
            }
        }
    }

    pub(crate) fn finish(mut self, height: u32) -> Option<Vec<Hash>> {
        if self.used != 0 {
            self.hashes.push(self.digest.finalize().into());
        }
        if height > MAX_HEIGHT || self.hashes.is_empty() || self.hashes.len() > 1 << height {
            return None;
        }
        self.hashes.resize(1 << height, [0; 32]);
        Some(self.hashes)
    }

    pub(crate) fn matches(self, height: u32, root: Hash) -> bool {
        self.finish(height)
            .is_some_and(|mut v| reduce(&mut v) == root)
    }
}
