//! 文件布局采用协议的逻辑偏移。进度、完成条件和倍率只使用用户选中的实际内容。
use super::{RecoveryError, StorageResult, files, sparse};
use crate::{Error, Protocol};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    ops::Range,
    path::{Path, PathBuf},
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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Manifest {
    /// 使用提交该布局的操作号。没有 BT 整片布局时不公开版本号。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<crate::controller::OperationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bt_binding: Option<String>, // 磁力来源与种子的完整内容标识分别保存
    pub layout: Layout,
    pub parts: Vec<Part>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_file: Option<OwnedFile>,
    // 取消选择不会删除已有用户文件。再次选中同一路径沿用登记的路径和分享授权。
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
    pub(crate) fn layout_revision(&self) -> Option<crate::controller::OperationId> {
        if matches!(self.layout, Layout::Torrent { .. }) {
            self.revision
        } else {
            None
        }
    }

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
        // 取消最后一个跨界片时保留已创建的 .parts。只有选中跨界片时才要求它存在。
        let valid = match &self.cross_file {
            Some(file) => file.path.is_absolute() && self.crossings().next().is_some(),
            None => !self.crossings().any(|(_, active)| active),
        };
        if !valid {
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
        // 保留请求路径作为重复添加的依据，实际占用的绝对路径随清单一起持久化。
        // 决定最终名称的是独占创建，不能只判断文件是否存在后再打开。
        if matches!(layout, Layout::Stream(_)) || protocol == Protocol::Ed2k {
            let (path, mut part) = parts.pop().ok_or(Error::InvalidInput)?;
            let requested = files::canonical(&path.ok_or(Error::InvalidInput)?)?;
            part.file = Some(OwnedFile::numbered(
                |index| numbered_output(&requested, index, OutputKind::File),
                check_path,
            )?);
            return Ok(Self {
                revision: None,
                bt_binding: None,
                layout,
                parts: vec![part],
                retained: Default::default(),
                cross_file: None,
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
                        // 只撤销本次独占创建且仍为空的普通文件。不能清空目录或删除冲突文件。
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
            revision: None,
            bt_binding: None,
            layout,
            parts: created,
            retained: Default::default(),
            cross_file: None,
            selected,
            length,
        };
        if result.crossings().any(|(_, active)| active) {
            match result.create_parts(id, check_path) {
                Ok(file) => {
                    result.cross_file = Some(file);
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
        self.indexed_slices(range)
            .map(|(_, part, span)| (part, span))
    }

    pub(crate) fn indexed_slices(
        &self,
        range: Range<u64>,
    ) -> impl Iterator<Item = (usize, &Part, Range<u64>)> {
        let start = self.parts.partition_point(|p| p.span.end <= range.start);
        self.parts[start..]
            .iter()
            .take_while(move |p| p.span.start < range.end)
            .enumerate()
            .filter_map(move |(index, p)| {
                let span = p.span.start.max(range.start)..p.span.end.min(range.end);
                (!span.is_empty()).then_some((start + index, p, span))
            })
    }

    pub fn eligible(&self, range: Range<u64>) -> bool {
        self.slices(range).all(|(part, _)| {
            (!part.skipped && part.file.is_none()) || (part.selected && part.share)
        })
    }
}

/// 目录名整体编号，文件名在最后一个扩展名前编号。
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OutputKind {
    File,
    Directory,
}

/// 根据原始请求路径生成候选，不访问磁盘。首轮沿用原名，后续给编号、扩展名预留空间。
/// 已登记的路径和内部 .parts 使用各自原有名称，不通过这里重新分配。
pub fn numbered_output(path: &Path, index: u32, kind: OutputKind) -> Result<PathBuf, Error> {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or(Error::InvalidInput)?;
    if index == 0 {
        return Ok(path.to_owned());
    }
    let split = if kind == OutputKind::File {
        name.rfind('.').filter(|&i| i != 0)
    } else {
        None
    };
    let (stem, ext) = name.split_at(split.unwrap_or(name.len()));
    let suffix = format!("（{index}）{ext}");
    let budget = 255usize.saturating_sub(suffix.len());
    let stem = &stem[..stem.floor_char_boundary(budget)];
    if stem.is_empty() {
        return Err(Error::InvalidInput);
    }
    Ok(path.with_file_name(format!("{stem}{suffix}")))
}

impl OwnedFile {
    pub(super) fn numbered(
        candidate: impl Fn(u32) -> Result<PathBuf, Error>,
        check: impl Fn(&Path) -> Result<(), Error>,
    ) -> Result<Self, RecoveryError> {
        for index in 0..=u32::MAX {
            let candidate = candidate(index)?;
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
        let owned = Self { path };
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

    /// 清理、重放和重新打开时只访问登记的绝对路径，不跟随同名符号链接。
    fn checked_entry(&self) -> Result<Option<fs::Metadata>, RecoveryError> {
        if !self.path.is_absolute() {
            return Err(Error::FileChanged.into());
        }
        // 即使叶子不存在也要确认父目录仍可达，区分卷离线与文件本身缺失。
        if files::resolve_parent(&self.path)? != self.path {
            return Err(Error::FileChanged.into());
        }
        let meta = files::metadata(&self.path).map_err(RecoveryError::output)?;
        if meta.as_ref().is_some_and(|m| !m.is_file()) {
            return Err(Error::FileChanged.into());
        }
        Ok(meta)
    }

    pub(super) fn check_for_resume(&self) -> Result<bool, RecoveryError> {
        match self.checked_entry() {
            Err(RecoveryError::Fatal(Error::FileChanged)) => {
                Err(RecoveryError::Blocked(super::RecoveryBlock::Output))
            }
            other => other.map(|entry| entry.is_some()),
        }
    }

    pub fn check(&self) -> Result<bool, Error> {
        Ok(self.checked_entry()?.is_some())
    }

    /// 仅在原目录可达且仍指向登记位置时重建。不能为离线卷建目录，也不能自动改名。
    pub(super) fn restore_missing(&self) -> Result<(), Error> {
        if !self.check()? {
            Self::create(self.path.clone())?;
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> Result<bool, Error> {
        Ok(self.checked_entry()?.is_some_and(|meta| meta.len() == 0))
    }

    pub fn unlink_empty(&self) -> Result<(), Error> {
        if self.is_empty()? {
            self.unlink()?;
        }
        Ok(())
    }

    /// 批量清理时由调用方统一同步同一父目录。
    pub(super) fn remove_entry(&self) -> Result<bool, Error> {
        if !self.check()? {
            return Ok(false);
        }
        fs::remove_file(&self.path).storage("remove", &self.path)?;
        Ok(true)
    }

    pub fn unlink(&self) -> Result<(), Error> {
        if self.remove_entry()? {
            files::sync_parent(&self.path)?;
        }
        Ok(())
    }
}
