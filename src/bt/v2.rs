//! BEP 52 文件树与片层。每个非空文件独立建树，重复文件共享只读树，分片状态始终独立。
use super::{
    BLOCK,
    BtError::{Metainfo, Unsupported, Wire},
    File, Result, Torrent,
    bencode::Value,
    merkle::{Hash, Layers, padding},
    meta::{Hashes, attributes, path_component},
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

// 限制重复根与深层共享前缀造成的内存放大。一个逻辑片对应一份选片状态。
pub(super) const MAX_PIECES: usize = 1 << 20;
const MAX_PATH_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct Tree {
    pub root: Hash,  // 整个文件的根
    pub base: u32,   // 片层距叶层的高度，单片文件按实际树高缩短
    pub height: u32, // 文件树高度
    pub length: u64, // 真实文件长度
    levels: Layers,  // 从片层到根，包含平衡树所需的零子树
}

impl Tree {
    fn parse(layers: &Value<'_>, root: Hash, length: u64, size: u32, count: usize) -> Result<Self> {
        let blocks = length.div_ceil(BLOCK as u64);
        let height = blocks.next_power_of_two().ilog2();
        let base = (size as usize / BLOCK).ilog2().min(height);
        let nodes = if count == 1 {
            if layers.get(&root).is_some() {
                return Err(Metainfo);
            }
            vec![root]
        } else {
            let raw = layers.field(&root)?.bytes()?;
            let (pieces, tail) = raw.as_chunks::<32>();
            if !tail.is_empty() || pieces.len() != count {
                return Err(Metainfo);
            }
            let mut hashes = pieces.to_vec();
            hashes.resize(count.next_power_of_two(), padding(base));
            hashes
        };
        let levels = Layers::verified(nodes, root).ok_or(Metainfo)?;
        Ok(Self {
            root,
            base,
            height,
            length,
            levels,
        })
    }

    pub fn node(&self, level: u32, index: u32) -> Result<Hash> {
        self.levels
            .node(level.checked_sub(self.base).ok_or(Wire)?, index)
            .ok_or(Wire)
    }
}

#[derive(Debug)]
pub(super) struct Span {
    pub start: u32,      // 在整份种子中的起始片号
    pub end: u64,        // 真实文件的逻辑结束偏移，不含下一文件前的空隙
    pub tree: Arc<Tree>, // 由元数据校验过的片层和上层节点
}

#[derive(Debug, Default)]
pub(super) struct Index {
    pub len: usize,                          // 包括未选文件的逻辑片数
    spans: Vec<Span>,                        // 按片号排序，排除零长文件
    pub by_root: BTreeMap<Hash, Vec<usize>>, // 同根文件的独立授权和存储位置
}

impl Index {
    pub fn file(&self, piece: u32) -> Result<&Span> {
        if piece as usize >= self.len {
            return Err(Wire);
        }
        let pos = self.spans.partition_point(|span| span.start <= piece);
        self.spans.get(pos.checked_sub(1).ok_or(Wire)?).ok_or(Wire)
    }
    pub fn candidates(&self, root: &Hash) -> impl Iterator<Item = &Span> {
        self.by_root
            .get(root)
            .into_iter()
            .flatten()
            .map(|&i| &self.spans[i])
    }
}

// 磁力和完整种子在读取片层前都要通过同一套布局检查。
pub(super) struct Layout {
    size: u32,                      // 协议片长
    files: Vec<File>,               // 文件树顺序决定偏移
    end: u64,                       // 上一个文件的结束位置
    paths: usize,                   // 剩余的路径预算
    pieces: usize,                  // 包括同根文件的全部逻辑片
    nonempty: Vec<(usize, Hash)>,   // 非空文件下标和对应文件根
    pub roots: BTreeMap<Hash, u64>, // 同根文件长度必须相同，按规范字典顺序请求片层
}

impl Layout {
    fn walk(&mut self, node: &Value<'_>, path: &mut Vec<String>) -> Result<()> {
        let items = node.dict()?;
        if items.is_empty() {
            return Err(Metainfo);
        }
        if let Some(leaf) = node.get(b"") {
            if path.is_empty() || items.len() != 1 || attributes(leaf)? {
                return Err(Metainfo);
            }
            let length = leaf.field(b"length")?.number()?;
            if length == 0 {
                if leaf.get(b"pieces root").is_some() {
                    return Err(Metainfo);
                }
            } else {
                let root: Hash = leaf
                    .field(b"pieces root")?
                    .bytes()?
                    .try_into()
                    .map_err(|_| Metainfo)?;
                if root == [0; 32] {
                    return Err(Metainfo);
                }
                self.nonempty(root, length)?;
            }
            self.paths = self
                .paths
                .checked_sub(path.iter().map(|p| p.len() + 1).sum())
                .ok_or(Unsupported)?;
            let end = self.end.checked_add(length).ok_or(Metainfo)?;
            self.files.push(File {
                path: path.clone(),
                length,
                padding: false,
                span: self.end..end,
            });
            self.end = end;
            return Ok(());
        }
        for (name, child) in items {
            path.push(path_component(name)?);
            self.walk(child, path)?;
            path.pop();
        }
        Ok(())
    }

    fn nonempty(&mut self, root: Hash, length: u64) -> Result<()> {
        let size = u64::from(self.size);
        let count = usize::try_from(length.div_ceil(size)).map_err(|_| Unsupported)?;
        // 哈希消息使用 32 位叶节点下标。即使只请求片层，也要先验证整棵树可寻址。
        if count > MAX_PIECES - self.pieces || length.div_ceil(BLOCK as u64) > 1u64 << 32 {
            return Err(Unsupported);
        }
        if self.roots.insert(root, length).is_some_and(|n| n != length) {
            return Err(Metainfo);
        }
        self.nonempty.push((self.files.len(), root));
        self.end = self.pieces as u64 * size;
        self.pieces += count;
        Ok(())
    }

    fn index(&self, layers: &Value<'_>) -> Result<Index> {
        for (key, _) in layers.dict()? {
            // 任何未被文件引用的树都不能用于响应对端。
            let hash: &Hash = (*key).try_into().map_err(|_| Metainfo)?;
            if !self.roots.contains_key(hash) {
                return Err(Metainfo);
            }
        }
        let mut index = Index {
            len: self.pieces,
            ..Index::default()
        };
        for &(file_id, root) in &self.nonempty {
            let file = &self.files[file_id];
            let ids = index.by_root.entry(root).or_default();
            let tree = if let Some(&id) = ids.first() {
                index.spans[id].tree.clone()
            } else {
                let count = file.length.div_ceil(u64::from(self.size)) as usize;
                Arc::new(Tree::parse(layers, root, file.length, self.size, count)?)
            };
            ids.push(index.spans.len());
            index.spans.push(Span {
                start: (file.span.start / u64::from(self.size)) as u32,
                end: file.span.end,
                tree,
            });
        }
        Ok(index)
    }
}

pub(super) fn inspect(
    info: &Value<'_>,
    size: u32,
    private: bool,
) -> Result<(Layout, Option<Torrent>)> {
    if !size.is_power_of_two() || size < BLOCK as u32 || attributes(info)? {
        return Err(Metainfo);
    }
    if let Some(name) = info.get(b"name") {
        path_component(name.bytes()?)?;
    }
    let mut layout = Layout {
        size,
        files: Vec::new(),
        end: 0,
        paths: MAX_PATH_BYTES,
        pieces: 0,
        nonempty: Vec::new(),
        roots: BTreeMap::new(),
    };
    layout.walk(info.field(b"file tree")?, &mut Vec::new())?;
    let multi = info.get(b"files").is_some();
    if !multi && info.get(b"pieces").is_none() && info.get(b"length").is_none() {
        return Ok((layout, None));
    }
    let legacy = Torrent::parse_v1(info, size, private)?;
    super::hybrid::validate(&legacy, &layout.files, layout.end, layout.pieces, multi)?;
    Ok((layout, Some(legacy)))
}

pub(super) fn parse(
    root: &Value<'_>,
    info: &Value<'_>,
    size: u32,
    private: bool,
) -> Result<Torrent> {
    let (layout, legacy) = inspect(info, size, private)?;
    let v2 = layout.index(root.field(b"piece layers")?)?;
    if let Some(legacy) = legacy {
        let Hashes::V1(v1) = legacy.hashes else {
            return Err(Metainfo);
        };
        return Ok(Torrent {
            files: layout.files,
            hashes: Hashes::Hybrid { v1, v2 },
            ..legacy
        });
    }
    let swarm: Hash = Sha256::digest(info.raw).into();
    let mut hash = [0; 20];
    hash.copy_from_slice(&swarm[..20]);
    Ok(Torrent {
        import: None,
        tiered: false,
        trackers: Vec::new(),
        info: info.raw.into(),
        hash,
        swarm,
        files: layout.files,
        length: layout.end,
        size,
        hashes: Hashes::V2(v2),
        private,
    })
}
