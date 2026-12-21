//! 文件布局采用协议的逻辑偏移。进度、完成条件和倍率只使用用户选中的实际内容。
use super::{Identity, RecoveryError, StorageResult, files, sparse};
use crate::{Error, Protocol};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    ops::Range,
    path::PathBuf,
};

/// 由协议层解析并校验元数据后建立。每个真实文件的父目录须存在，内核独占创建文件。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Layout {
    /// HTTP 流，记录用户期望的文件名。实际输出冲突时在扩展名前自动编号。
    Stream(PathBuf),
    /// 按逻辑顺序排列。仅 BT 支持多个条目、私有分片区及虚拟填充。
    Files(Vec<Entry>),
    /// BT 协议布局。片长和原始文件顺序共同决定哪些片需要整片保存。
    Torrent {
        piece_length: u32,
        entries: Vec<Entry>,
    },
}

/// BT 种子按原始文件顺序传入 Selected、Skip 与显式的 Padding。仅选中文件需要绝对路径。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Entry {
    Selected {
        path: PathBuf,
        length: u64,
        share: bool,
    }, // 输出文件，分享授权可独立关闭
    Private {
        path: PathBuf,
        length: u64,
    }, // 仅适用于底层 Files 布局，Torrent 不接受逐文件暂存路径
    /// 未选的真实文件，保留逻辑位置但不创建文件。
    Skip(u64),
    Padding(u64), // 逻辑零字节，不创建文件
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Part {
    pub span: Range<u64>,
    pub file: Option<OwnedFile>,
    #[serde(default)]
    pub skipped: bool,
    pub selected: bool,
    pub share: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct OwnedFile {
    pub path: PathBuf,
    pub identity: Identity,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bt_binding: Option<String>, // 磁力来源与种子的完整内容标识分别保存
    pub layout: Layout,
    pub parts: Vec<Part>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_file: Option<OwnedFile>,
    // 无此标记的历史清单按旧布局一次性转换，不能检查正文猜测格式。
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub indexed_parts: bool,
    // 取消选择不会删除已有用户文件。再次选中同一路径必须同时核实原身份和分享授权。
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub retained: std::collections::BTreeMap<usize, (OwnedFile, bool)>,
    pub selected: u64,
    pub length: u64,
}

struct Plan {
    parts: Vec<(Option<PathBuf>, Part)>,
    length: u64,
    selected: u64,
}

impl Layout {
    fn plan(&self, protocol: Protocol) -> Result<Plan, Error> {
        let entries = match self {
            Layout::Torrent { piece_length, .. }
                if protocol != Protocol::Bt || *piece_length == 0 =>
            {
                return Err(Error::InvalidInput);
            }
            Layout::Files(entries) | Layout::Torrent { entries, .. } => {
                if !entries.iter().any(|e| matches!(e, Entry::Selected { .. })) {
                    return Err(Error::InvalidInput);
                }
                if protocol != Protocol::Bt && entries.len() != 1 {
                    return Err(Error::Unsupported);
                }
                std::borrow::Cow::Borrowed(entries.as_slice())
            }
            Layout::Stream(_) if protocol != Protocol::Http => return Err(Error::Unsupported),
            Layout::Stream(path) => std::borrow::Cow::Owned(vec![Entry::Selected {
                path: path.clone(),
                length: u64::MAX,
                share: false,
            }]),
        };
        let mut parts = Vec::new();
        let mut start = 0u64;
        let mut selected = 0u64;
        for entry in entries.iter() {
            let (path, n, chosen, share) = match entry {
                Entry::Selected {
                    path,
                    length,
                    share,
                } => (
                    Some(path),
                    *length,
                    true,
                    *share && protocol != Protocol::Http,
                ),
                Entry::Skip(n) if matches!(self, Layout::Torrent { .. }) => {
                    (None, *n, false, false)
                }
                Entry::Skip(_) => return Err(Error::InvalidInput),
                Entry::Private { .. } if matches!(self, Layout::Torrent { .. }) => {
                    return Err(Error::InvalidInput);
                }
                Entry::Private { path, length } => (Some(path), *length, false, false),
                Entry::Padding(n) => (None, *n, false, false),
            };
            let end = start.checked_add(n).ok_or(Error::InvalidInput)?;
            if chosen {
                selected += n;
            }
            parts.push((
                path.cloned(),
                Part {
                    span: start..end,
                    file: None,
                    skipped: matches!(entry, Entry::Skip(_)),
                    selected: chosen,
                    share,
                },
            ));
            start = end;
        }
        if let Layout::Torrent { piece_length, .. } = self
            && start.div_ceil(u64::from(*piece_length)) > u64::from(u32::MAX)
        {
            return Err(Error::InvalidInput);
        }
        let (length, selected) = if matches!(self, Self::Stream(_)) {
            (0, 0)
        } else {
            (start, selected)
        };
        Ok(Plan {
            parts,
            length,
            selected,
        })
    }
}

impl Manifest {
    // 复原时从用户选择重算布局。不得直接信任缓存的授权、大小或区间边界。
    pub fn validate(&self, protocol: Protocol) -> Result<(), Error> {
        let plan = self
            .layout
            .plan(protocol)
            .map_err(|_| Error::InvalidStore)?;
        if self.length != plan.length
            || self.selected != plan.selected
            || self.parts.len() != plan.parts.len()
        {
            return Err(Error::InvalidStore);
        }
        for (actual, (path, expected)) in self.parts.iter().zip(plan.parts) {
            if actual.span != expected.span
                || actual.skipped != expected.skipped
                || actual.selected != expected.selected
                || actual.share != expected.share
                || actual.file.is_some() != path.is_some()
                || actual.file.as_ref().is_some_and(|f| !f.path.is_absolute())
            {
                return Err(Error::InvalidStore);
            }
        }
        if self.cross_file.is_some() != !self.cross_index().is_empty()
            || self
                .cross_file
                .as_ref()
                .is_some_and(|f| !f.path.is_absolute())
        {
            return Err(Error::InvalidStore);
        }
        for (i, (file, _)) in &self.retained {
            if !self.parts.get(*i).is_some_and(|p| p.skipped) || !file.path.is_absolute() {
                return Err(Error::InvalidStore);
            }
        }
        Ok(())
    }

    pub fn single(&self) -> Option<&OwnedFile> {
        if self.parts.len() != 1 || self.stream() {
            return None;
        }
        self.parts.first()?.file.as_ref()
    }

    pub fn relocate(&mut self, path: PathBuf) -> Result<(), Error> {
        if self.single().is_none() {
            return Err(Error::Unsupported);
        }
        self.parts[0].file.as_mut().ok_or(Error::InvalidStore)?.path = path;
        Ok(())
    }

    pub fn stream(&self) -> bool {
        matches!(self.layout, Layout::Stream(_))
    }

    pub fn create(
        layout: Layout,
        protocol: Protocol,
        id: crate::TaskId,
        check_path: impl Fn(&std::path::Path) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let Plan {
            mut parts,
            selected,
            length,
        } = layout.plan(protocol)?;
        // 保留请求路径作为重复添加的依据，实际占用路径和身份随清单一起持久化。
        // 决定最终名称的是独占创建，不能只判断文件是否存在后再打开。
        if let Layout::Stream(path) = &layout {
            let mut part = parts.pop().ok_or(Error::InvalidInput)?.1;
            part.file = Some(OwnedFile::numbered(files::canonical(path)?, check_path)?);
            return Ok(Self {
                bt_binding: None,
                layout,
                parts: vec![part],
                retained: Default::default(),
                cross_file: None,
                indexed_parts: false,
                selected,
                length,
            });
        }
        let mut paths = HashSet::new();
        for (path, _) in &mut parts {
            if let Some(path) = path {
                *path = files::canonical(path)?;
                check_path(path)?;
                if !paths.insert(path.clone()) || files::occupied(path)? {
                    return Err(Error::Conflict);
                }
            }
        }
        let mut created: Vec<Part> = Vec::new();
        for (path, mut part) in parts {
            if let Some(path) = path {
                match OwnedFile::create(path) {
                    Ok(file) => part.file = Some(file),
                    Err(error) => {
                        // 只撤销本次独占创建且身份不变的文件。不能清空目录或删除冲突文件。
                        for previous in &created {
                            if let Some(file) = &previous.file {
                                let _ = file.unlink_empty();
                            }
                        }
                        return Err(error);
                    }
                }
            }
            created.push(part);
        }
        let mut result = Self {
            bt_binding: None,
            layout,
            parts: created,
            retained: Default::default(),
            cross_file: None,
            indexed_parts: false,
            selected,
            length,
        };
        if !result.cross_index().is_empty() {
            match result.create_parts(id, check_path) {
                Ok(file) => {
                    result.cross_file = Some(file);
                    result.indexed_parts = true;
                }
                Err(error) => {
                    for file in result.files() {
                        let _ = file.unlink_empty();
                    }
                    return Err(error.into());
                }
            }
        }
        Ok(result)
    }

    pub fn files(&self) -> impl Iterator<Item = &OwnedFile> {
        self.parts
            .iter()
            .filter_map(|p| p.file.as_ref())
            .chain(self.cross_file.as_ref())
    }

    pub(super) fn claims(&self) -> impl Iterator<Item = &OwnedFile> {
        self.files()
            .chain(self.retained.values().map(|(file, _)| file))
    }

    pub fn slices(&self, range: Range<u64>) -> impl Iterator<Item = (&Part, Range<u64>)> {
        let start = self.parts.partition_point(|p| p.span.end <= range.start);
        self.parts[start..]
            .iter()
            .take_while(move |p| p.span.start < range.end)
            .filter_map(move |p| {
                let span = p.span.start.max(range.start)..p.span.end.min(range.end);
                (!span.is_empty()).then_some((p, span))
            })
    }

    pub fn eligible(&self, range: Range<u64>) -> bool {
        self.slices(range).all(|(part, _)| {
            (!part.skipped && part.file.is_none()) || (part.selected && part.share)
        })
    }
}

impl OwnedFile {
    pub(super) fn numbered(
        path: PathBuf,
        check: impl Fn(&std::path::Path) -> Result<(), Error>,
    ) -> Result<Self, RecoveryError> {
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or(Error::InvalidInput)?;
        let suffix = path
            .extension()
            .and_then(|v| v.to_str())
            .map(|ext| format!(".{ext}"))
            .unwrap_or_default();
        for index in 0..=u32::MAX {
            let candidate = if index == 0 {
                path.clone()
            } else {
                path.with_file_name(format!("{stem} ({index}){suffix}"))
            };
            // 归属查询访问数据库，创建文件访问输出卷，二者失败时的恢复策略不同。
            match check(&candidate) {
                Err(Error::Conflict) => continue,
                result => result?,
            }
            match Self::create(candidate) {
                Err(Error::Conflict) => continue,
                result => return result.map_err(RecoveryError::output),
            }
        }
        Err(Error::Conflict.into())
    }

    pub(super) fn create(path: PathBuf) -> Result<Self, Error> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = match options.open(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(Error::Conflict),
            result => result.storage("create", &path)?,
        };
        sparse::prepare(&file, &path);
        let identity = Identity::of(&file.metadata().storage("metadata", &path)?)?;
        if !identity.matches(&path)? {
            return Err(Error::FileChanged);
        }
        let owned = Self { path, identity };
        if let Err(error) = file
            .sync_all()
            .storage("sync_create", &owned.path)
            .and_then(|()| files::sync_parent(&owned.path))
        {
            drop(file);
            let _ = owned.unlink_empty();
            return Err(error);
        }
        Ok(owned)
    }

    pub fn check(&self) -> Result<bool, Error> {
        if self.path.is_absolute() && !files::occupied(&self.path)? {
            return Ok(false);
        }
        if !self.path.is_absolute() || files::canonical(&self.path)? != self.path {
            return Err(Error::FileChanged);
        }
        match Identity::inspect(&self.path)? {
            None => Ok(false),
            Some(id) if id == self.identity => Ok(true),
            _ => Err(Error::FileChanged),
        }
    }

    pub fn unlink_empty(&self) -> Result<(), Error> {
        if self.check()? && self.path.metadata().storage("metadata", &self.path)?.len() == 0 {
            self.unlink()?;
        }
        Ok(())
    }

    pub fn unlink(&self) -> Result<(), Error> {
        if self.check()? {
            fs::remove_file(&self.path).storage("remove", &self.path)?;
            files::sync_parent(&self.path)?;
        }
        Ok(())
    }
}
