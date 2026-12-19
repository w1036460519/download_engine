//! 文件布局采用协议的逻辑偏移。进度、完成条件和倍率只使用用户选中的实际内容。
use super::{Identity, files};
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
}

/// 使用绝对路径。私有分片区使用专门的暂存路径，禁止传入未选文件的用户路径。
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
    }, // 跨界片校验所需的私有稀疏文件
    Padding(u64), // 逻辑零字节，不创建文件
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Part {
    pub span: Range<u64>,
    pub file: Option<OwnedFile>,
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
            Layout::Files(entries) => {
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
                    selected: chosen,
                    share,
                },
            ));
            start = end;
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
                || actual.selected != expected.selected
                || actual.share != expected.share
                || actual.file.is_some() != path.is_some()
                || actual.file.as_ref().is_some_and(|f| !f.path.is_absolute())
            {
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
                selected,
                length,
            });
        }
        let mut paths = HashSet::new();
        for (path, _) in &mut parts {
            if let Some(path) = path {
                *path = files::canonical(path)?;
                check_path(path)?;
                if !paths.insert(path.clone()) || path.symlink_metadata().is_ok() {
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
        Ok(Self {
            bt_binding: None,
            layout,
            parts: created,
            selected,
            length,
        })
    }

    pub fn files(&self) -> impl Iterator<Item = &OwnedFile> {
        self.parts.iter().filter_map(|p| p.file.as_ref())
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
        self.slices(range)
            .all(|(part, _)| part.file.is_none() || (part.selected && part.share))
    }
}

impl OwnedFile {
    fn numbered(
        path: PathBuf,
        check: impl Fn(&std::path::Path) -> Result<(), Error>,
    ) -> Result<Self, Error> {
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
            match check(&candidate).and_then(|()| Self::create(candidate)) {
                Err(Error::Conflict) => continue,
                result => return result,
            }
        }
        Err(Error::Conflict)
    }

    fn create(path: PathBuf) -> Result<Self, Error> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&path).map_err(|err| {
            if err.kind() == std::io::ErrorKind::AlreadyExists {
                Error::Conflict
            } else {
                Error::Storage
            }
        })?;
        let identity = Identity::of(&file.metadata().map_err(|_| Error::Storage)?)?;
        if !identity.matches(&path)? {
            return Err(Error::FileChanged);
        }
        file.sync_all().map_err(|_| Error::Storage)?;
        files::sync_parent(&path)?;
        Ok(Self { path, identity })
    }

    pub fn check(&self) -> Result<bool, Error> {
        if self.path.is_absolute()
            && self
                .path
                .symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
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
        if self.check()? && self.path.metadata().map_err(|_| Error::Storage)?.len() == 0 {
            self.unlink()?;
        }
        Ok(())
    }

    pub fn unlink(&self) -> Result<(), Error> {
        if self.check()? {
            fs::remove_file(&self.path).map_err(|_| Error::Storage)?;
            files::sync_parent(&self.path)?;
        }
        Ok(())
    }
}
