//! ut_metadata 只携带 info。先认证完整身份，再按文件根收集片层，最后复用完整种子的严格解析入口。
use super::{Magnet, Metadata};
use crate::bt::{
    BLOCK,
    BtError::{self, Metainfo, Unsupported},
    Result,
    bencode::{self, Value},
    file_tree,
    merkle::{Hash, padding},
    proof::{MAX_COUNT, Query},
};
pub(super) struct Plan {
    bytes: Vec<u8>,         // 已认证的原始 info 包装为最小种子
    pub layers: Vec<Layer>, // 同一文件根只请求一份
}

pub(super) struct Layer {
    root: Hash, // 来自已认证的文件树
    base: u32,  // 片层相对叶块的高度
    count: u32, // 实际片数，不包括平衡树的补齐项
}

impl Layer {
    pub fn queries(&self) -> impl Iterator<Item = Query> + '_ {
        let width = self.count.next_power_of_two();
        (0..self.count)
            .step_by(MAX_COUNT as usize)
            .map(move |index| {
                let count = (self.count - index).next_power_of_two().clamp(2, MAX_COUNT);
                Query {
                    root: self.root,
                    base: self.base,
                    index,
                    count,
                    proof: width.ilog2() - 1,
                }
            })
    }
    pub fn begin(&self, out: &mut Vec<u8>) {
        out.extend(b"32:");
        out.extend(self.root);
        out.extend(format!("{}:", self.count * 32).bytes());
    }

    pub fn append(&self, out: &mut Vec<u8>, q: Query, nodes: &[Hash]) -> Result<()> {
        q.verify(nodes)?;
        let n = (self.count - q.index).min(q.count) as usize;
        let pad = padding(self.base);
        if nodes[n..q.count as usize].iter().any(|h| *h != pad) {
            return Err(BtError::Proof);
        }
        out.extend(nodes[..n].as_flattened());
        Ok(())
    }
}

impl Plan {
    pub fn new(magnet: &Magnet, raw: Vec<u8>) -> Result<Self> {
        if !magnet.identity.verify(&raw) {
            return Err(BtError::Identity);
        }
        let info = bencode::decode(&raw)?;
        let modern = match info.get(b"meta version").map(Value::number).transpose()? {
            Some(2) => true,
            None => false,
            _ => return Err(Unsupported),
        };
        let tree = matches!(magnet.identity, crate::bt::InfoHash::Sha256(_));
        if tree && !modern || !tree && info.get(b"pieces").is_none() {
            return Err(BtError::Identity);
        }
        if let Some(private) = info.get(b"private") {
            match private.number()? {
                0 => {}
                1 => return Err(BtError::Private),
                _ => return Err(Metainfo),
            }
        }
        let mut layers = Vec::new();
        let mut total = raw.len() + 8;
        if tree {
            let size =
                u32::try_from(info.field(b"piece length")?.number()?).map_err(|_| Metainfo)?;
            let layout = file_tree::inspect(&info, size)?;
            total += b"12:piece layersde".len();
            for (root, len) in layout.roots {
                if len > u64::from(size) {
                    let count = len.div_ceil(u64::from(size)) as u32;
                    total += 35 + format!("{}:", count * 32).len() + count as usize * 32;
                    layers.push(Layer {
                        root,
                        base: (size as usize / BLOCK).ilog2(),
                        count,
                    });
                }
            }
        }
        if total > bencode::MAX_BYTES {
            return Err(Unsupported);
        }
        let mut bytes = Vec::with_capacity(total);
        bytes.extend(b"d4:info");
        bytes.extend(raw);
        if tree {
            bytes.extend(b"12:piece layersd");
        }
        Ok(Self { bytes, layers })
    }

    pub fn output(&mut self) -> (&[Layer], &mut Vec<u8>) {
        (&self.layers, &mut self.bytes)
    }

    pub fn finish(mut self, magnet: &Magnet) -> Result<Metadata> {
        if matches!(magnet.identity, crate::bt::InfoHash::Sha256(_)) {
            self.bytes.push(b'e');
        }
        self.bytes.push(b'e');
        let metadata = Metadata::selected(self.bytes.into(), magnet.identity)?;
        magnet.verify(metadata.torrent())?;
        Ok(metadata)
    }
}
