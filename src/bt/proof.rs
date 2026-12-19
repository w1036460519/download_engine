//! BEP 52 哈希消息。每个请求按文件内的层和下标寻址，响应必须和原请求逐字段匹配。
use super::{
    BLOCK,
    BtError::{self, Proof, Wire},
    Result, Torrent,
    merkle::{Hash, parent, reduce},
    v2::Tree,
    wire::{Block, frame},
};
use sha2::{Digest, Sha256};

pub(super) const HEADER: usize = 48;
pub(super) const MAX_COUNT: u32 = 512;
pub(super) const MAX_HASHES: usize = MAX_COUNT as usize + 31;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Query {
    pub root: Hash, // 文件根
    pub base: u32,  // 相对叶层的高度
    pub index: u32, // 本层起始节点
    pub count: u32, // 本层连续节点数
    pub proof: u32, // 请求的祖先层数，含被省略的内部节点
}

impl Query {
    pub fn decode(header: [u8; HEADER]) -> Self {
        let (root, tail) = header.split_at(32);
        let mut hash = [0; 32];
        hash.copy_from_slice(root);
        let mut fields = [0; 4];
        for (part, dest) in tail.as_chunks::<4>().0.iter().zip(&mut fields) {
            *dest = u32::from_be_bytes(*part);
        }
        let [base, index, count, proof] = fields;
        Self {
            root: hash,
            base,
            index,
            count,
            proof,
        }
    }

    pub fn frame(self, kind: u8, hashes: &[Hash]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER + 32 * hashes.len());
        bytes.extend(self.root);
        for field in [self.base, self.index, self.count, self.proof] {
            bytes.extend(field.to_be_bytes());
        }
        for hash in hashes {
            bytes.extend(hash);
        }
        frame(kind, &bytes)
    }

    pub fn valid(self, tree: &Tree) -> bool {
        self.root == tree.root
            && (self.base == 0 || self.base == tree.base)
            && self.base < tree.height
            && self.proof < tree.height - self.base
            && (2..=MAX_COUNT).contains(&self.count)
            && self.count.is_power_of_two()
            && self.index.is_multiple_of(self.count)
            && u64::from(self.index) + u64::from(self.count) <= 1u64 << (tree.height - self.base)
    }

    // 完整子树内部的兄弟节点可自行计算。只有更高层的兄弟摘要出现在报文中。
    pub fn end_level(self) -> u32 {
        self.base + (self.proof + 1).max(self.count.ilog2())
    }

    pub fn response_len(self) -> usize {
        (self.count + self.end_level() - self.base - self.count.ilog2()) as usize
    }

    pub(super) fn verify(self, nodes: &[Hash]) -> Result<()> {
        if nodes.len() != self.response_len() {
            return Err(Wire);
        }
        let (base, proof) = nodes.split_at(self.count as usize);
        let mut digest = reduce(&mut base.to_vec());
        let mut index = self.index / self.count;
        for &sibling in proof {
            digest = if index & 1 == 0 {
                parent(digest, sibling)
            } else {
                parent(sibling, digest)
            };
            index >>= 1;
        }
        if index != 0 || digest != self.root {
            return Err(Proof);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Check {
    declined: bool,       // 拒绝提供证明时仍由已验证的片层校验整片
    query: Option<Query>, // 已验证的叶块组，最多 512 个
    hashes: Vec<Hash>,    // 不跨组或跨片复用
    digest: Sha256,       // 请求窗口可能小于一个叶块
}

impl Check {
    pub fn needed(&self, meta: &Torrent, block: Block) -> Result<Option<Query>> {
        let Some(index) = meta.v2() else {
            return Ok(None);
        };
        let file = index.file(block.index)?;
        let tree = &file.tree;
        // 片层已等于叶层时，元数据本身提供了所有叶块摘要。
        if self.declined || tree.base == 0 {
            return Ok(None);
        }
        let count = MAX_COUNT.min(1 << tree.base);
        let leaf = ((block.index - file.start) << tree.base) + block.begin / BLOCK as u32;
        let query = Query {
            root: tree.root,
            base: 0,
            index: leaf / count * count,
            count,
            proof: tree.height - 1,
        };
        Ok((self.query != Some(query)).then_some(query))
    }

    pub fn accept(&mut self, query: Query, response: Option<Vec<Hash>>) -> Result<()> {
        if let Some(mut hashes) = response {
            query.verify(&hashes)?;
            hashes.truncate(query.count as usize);
            self.hashes = hashes;
            self.query = Some(query);
        } else {
            self.declined = true;
            self.query = None;
            self.hashes.clear();
        }
        Ok(())
    }

    pub fn received(&mut self, block: Block, data: &[u8], last: bool) -> Result<()> {
        let Some(query) = self.query else {
            return Ok(());
        };
        self.digest.update(data);
        if last || (block.begin + block.length).is_multiple_of(BLOCK as u32) {
            let offset = block.begin / BLOCK as u32 % query.count;
            let actual: Hash = self.digest.finalize_reset().into();
            if self.hashes.get(offset as usize) != Some(&actual) {
                return Err(BtError::Integrity(block.index));
            }
        }
        Ok(())
    }
}
