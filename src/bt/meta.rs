//! BEP 3、BEP 47 与 BEP 52 元数据入口。种子路径仅供展示和选择，不直接作为文件系统指令。
use super::{
    BtError::{Metainfo, Unsupported},
    Result,
    bencode::{self, Value},
    v2,
};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::{collections::BTreeSet, ops::Range};

/// 一个逻辑文件。真实文件按种子顺序映射到调用方授权的路径，填充不占磁盘。
#[derive(Debug)]
pub struct File {
    pub path: Vec<String>, // v1 含顶层名称，纯 v2 使用文件树路径，无名填充可为空
    pub length: u64,       // 文件的逻辑长度
    pub padding: bool,     // 仅由零字节组成
    pub(super) span: Range<u64>, // 对齐后的协议逻辑范围
}

#[derive(Debug)]
pub(super) enum Hashes {
    V1(Vec<[u8; 20]>),
    V2(v2::Index),
    Hybrid { v1: Vec<[u8; 20]>, v2: v2::Index },
}

impl Hashes {
    pub fn len(&self) -> usize {
        match self {
            Self::V1(pieces) => pieces.len(),
            Self::V2(index) | Self::Hybrid { v2: index, .. } => index.len,
        }
    }
}

/// 已验证的 v1、纯 v2 或混合种子。完整任务标识和握手中的 20 字节地址分开保留。
pub struct Torrent {
    pub(super) import: Option<Box<super::catalog::Import>>, // 只持有到绑定任务，在提交时移交存储层
    pub(super) tiered: bool, // 记录原始种子是否含 announce-list，仅用于目录数据往返
    pub(super) trackers: Vec<Vec<url::Url>>, // 外层 Tracker 分组，不作为可信授权或对外交换的内容
    pub(super) info: std::sync::Arc<[u8]>, // 完整原始字典，供 BEP 9 交换，不包含外部 Tracker 或片层
    pub(super) hash: [u8; 20], // 握手中的寻址字段
    pub(super) swarm: [u8; 32], // 原始 info 字典的完整 SHA-256
    pub(super) files: Vec<File>, // 用户可映射的文件列表
    pub(super) length: u64,  // 协议地址空间长度，包含中间对齐空隙
    pub(super) size: u32,    // 标准片长
    pub(super) hashes: Hashes, // 对应版本的校验依据
    pub(super) private: bool, // 是否限制对端来源
}

impl std::fmt::Debug for Torrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 避免调试输出包含完整种子、私有文件名和全部哈希树。
        f.debug_struct("Torrent")
            .field("files", &self.files.len())
            .field("pieces", &self.hashes.len())
            .field("length", &self.length)
            .field("private", &self.private)
            .finish_non_exhaustive()
    }
}

fn component(value: &Value<'_>) -> Result<String> {
    path_component(value.bytes()?)
}
pub(super) fn path_component(bytes: &[u8]) -> Result<String> {
    let s = std::str::from_utf8(bytes).map_err(|_| Metainfo)?;
    if matches!(s, "" | "." | "..")
        || s.len() > 255
        || s.contains(['/', '\\', ':'])
        || s.chars().any(char::is_control)
    {
        return Err(Metainfo);
    }
    Ok(s.to_owned())
}

pub(super) fn attributes(value: &Value<'_>) -> Result<bool> {
    let flags = value
        .get(b"attr")
        .map(Value::bytes)
        .transpose()?
        .unwrap_or_default();
    if flags.contains(&b'l') || value.get(b"symlink path").is_some() {
        return Err(Unsupported);
    }
    Ok(flags.contains(&b'p'))
}

impl Torrent {
    /// 从完整 .torrent 字节读取 v1、纯 v2 或混合布局。拒绝非规范编码、链接、路径冲突和不一致的片数。
    /// 输入最多 16 MiB，嵌套不超过 48 层。混合种子的两套布局、片层和真实文件顺序必须一致。
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        Self::parse_input(bytes, false)
    }

    /// 库中已存有交换内容，读取时不再产生一份用于添加任务的副本。
    pub(crate) fn decode_stored(bytes: &[u8]) -> Result<Self> {
        Self::from_root(&bencode::decode(bytes)?)
    }

    pub(super) fn from_root(root: &Value<'_>) -> Result<Self> {
        let mut torrent = Self::parse_info(root)?;
        torrent.tiered = root.get(b"announce-list").is_some();
        torrent.trackers = super::tracker::tiers(root);
        Ok(torrent)
    }

    /// 返回外层 Tracker 提示，按 BEP 12 分组。可能含访问参数，不能作为日志或自动访问授权。
    pub fn trackers(&self) -> &[Vec<url::Url>] {
        &self.trackers
    }

    fn parse_info(root: &Value<'_>) -> Result<Self> {
        let info = root.field(b"info")?;
        let version = info.get(b"meta version").map(Value::number).transpose()?;
        match version {
            Some(2) if info.get(b"file tree").is_some() => {}
            None if info.get(b"file tree").is_none() && root.get(b"piece layers").is_none() => {}
            _ => return Err(Unsupported),
        }
        let size = u32::try_from(info.field(b"piece length")?.number()?).map_err(|_| Metainfo)?;
        if size == 0 || attributes(info)? {
            return Err(Metainfo);
        }
        let private = match info.get(b"private").map(Value::number).transpose()? {
            Some(1) => true,
            None | Some(0) => false,
            _ => return Err(Metainfo),
        };
        if version == Some(2) {
            return v2::parse(root, info, size, private);
        }
        Self::parse_v1(info, size, private)
    }

    pub(super) fn parse_v1(info: &Value<'_>, size: u32, private: bool) -> Result<Self> {
        let name = component(info.field(b"name")?)?;
        let hybrid = info.get(b"meta version").is_some();
        // 一些客户端优先使用 UTF-8 扩展字段。两种读法若会得到不同布局，禁止加入混合网络。
        if hybrid
            && let Some(alias) = info.get(b"name.utf-8")
            && alias.raw != info.field(b"name")?.raw
        {
            return Err(Metainfo);
        }
        let mut files = Vec::new();
        let mut length = 0u64;
        match (info.get(b"length"), info.get(b"files")) {
            (Some(n), None) => {
                length = n.number()?;
                files.push(File {
                    path: vec![name],
                    length,
                    padding: false,
                    span: 0..length,
                });
            }
            (None, Some(list)) => {
                let mut paths = BTreeSet::new();
                for entry in list.list()? {
                    let n = entry.field(b"length")?.number()?;
                    let end = length.checked_add(n).ok_or(Metainfo)?;
                    let padding = attributes(entry)?;
                    if hybrid
                        && !padding
                        && let Some(alias) = entry.get(b"path.utf-8")
                        && alias.raw != entry.field(b"path")?.raw
                    {
                        return Err(Metainfo);
                    }
                    // 防止一条很短的元数据触发数 GiB 的同步虚拟零哈希。
                    if padding && n > u64::from(super::MAX_PADDING) {
                        return Err(Unsupported);
                    }
                    if padding
                        && (n == 0 || n >= u64::from(size) || !end.is_multiple_of(u64::from(size)))
                    {
                        return Err(Metainfo);
                    }
                    let mut path = Vec::new();
                    if let Some(parts) = entry.get(b"path") {
                        let parts = parts.list()?;
                        if parts.is_empty() || parts.len() > 128 {
                            return Err(Metainfo);
                        }
                        path.push(name.clone());
                        for p in parts {
                            path.push(component(p)?);
                        }
                    } else if !padding {
                        return Err(Metainfo);
                    }
                    if !padding && !paths.insert(path.clone()) {
                        return Err(Metainfo);
                    }
                    files.push(File {
                        path,
                        length: n,
                        padding,
                        span: length..end,
                    });
                    length = end;
                }
                if paths.is_empty() {
                    return Err(Metainfo);
                }
                // 按分量排序后，父路径若也是文件，其首个子路径必定紧跟在后。
                if paths
                    .iter()
                    .zip(paths.iter().skip(1))
                    .any(|(a, b)| b.starts_with(a))
                {
                    return Err(Metainfo);
                }
            }
            _ => return Err(Metainfo),
        }
        let pieces = info.field(b"pieces")?.bytes()?;
        let (hashes, tail) = pieces.as_chunks::<20>();
        if !tail.is_empty() || hashes.len() as u64 != length.div_ceil(u64::from(size)) {
            return Err(Metainfo);
        }
        Ok(Self {
            import: None,
            tiered: false,
            trackers: Vec::new(),
            info: info.raw.into(),
            hash: Sha1::digest(info.raw).into(),
            swarm: Sha256::digest(info.raw).into(),
            files,
            length,
            size,
            hashes: Hashes::V1(hashes.to_vec()),
            private,
        })
    }
    /// 默认出站握手使用的 20 字节标识。混合种子从 v1 发起，允许协商升级。
    /// 纯 v2 仅在握手寻址时截短 SHA-256。
    pub fn info_hash(&self) -> [u8; 20] {
        self.hash
    }
    /// 返回原始 info 字典的 SHA-1。纯 v2 未声明 v1 布局，返回 None。
    pub fn info_hash_v1(&self) -> Option<[u8; 20]> {
        (!matches!(self.hashes, Hashes::V2(_))).then_some(self.hash)
    }

    /// 返回纯 v2 或混合种子的完整 SHA-256，v1 种子返回 None。
    pub fn info_hash_v2(&self) -> Option<[u8; 32]> {
        self.v2().map(|_| self.swarm)
    }

    pub(super) fn v2(&self) -> Option<&v2::Index> {
        match &self.hashes {
            Hashes::V2(index) | Hashes::Hybrid { v2: index, .. } => Some(index),
            Hashes::V1(_) => None,
        }
    }
    pub(crate) fn evidence(&self, index: u32) -> Result<crate::storage::Evidence> {
        use crate::storage::Evidence;
        match &self.hashes {
            Hashes::V1(hashes) => Ok(Evidence::BtV1 {
                piece: *hashes.get(index as usize).ok_or(super::BtError::Wire)?,
            }),
            Hashes::V2(v2) | Hashes::Hybrid { v2, .. } => {
                let file = v2.file(index)?;
                let root = file.tree.node(file.tree.base, index - file.start)?;
                if let Hashes::Hybrid { v1, .. } = &self.hashes {
                    let padding = self.v1_span(index)?.end - self.span(index)?.end;
                    return Ok(Evidence::BtHybridPiece {
                        piece: v1[index as usize],
                        root,
                        height: file.tree.base,
                        padding: u32::try_from(padding).map_err(|_| Metainfo)?,
                    });
                }
                Ok(Evidence::BtV2Piece {
                    root,
                    height: file.tree.base,
                })
            }
        }
    }
    /// 返回种子中的全部文件，包含 v1 显式填充和零长条目。纯 v2 和混合种子的对齐空隙由 add 自动生成。
    pub fn files(&self) -> &[File] {
        &self.files
    }
    /// 返回协议片长，末片可比该值短。
    pub fn piece_length(&self) -> u32 {
        self.size
    }
    /// 私有种子只允许由所属 Tracker 提供来源。
    pub fn is_private(&self) -> bool {
        self.private
    }

    // v1 对端可请求填充区。混合种子的正常下载和存储始终只使用真实范围。
    pub(super) fn v1_span(&self, index: u32) -> Result<Range<u64>> {
        let start = self.span(index)?.start;
        Ok(start..self.length.min(start + u64::from(self.size)))
    }

    pub(crate) fn span(&self, index: u32) -> Result<Range<u64>> {
        if index as usize >= self.hashes.len() {
            return Err(super::BtError::Wire);
        }
        let start = u64::from(index) * u64::from(self.size);
        let end = match self.v2() {
            Some(indexes) => indexes.file(index)?.end,
            None => self.length,
        };
        Ok(start..end.min(start + u64::from(self.size)))
    }
}
