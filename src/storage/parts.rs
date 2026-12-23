//! 每个跨文件片以原始片号命名，正文从偏移零开始，无文件头。旧布局仍按原记录头寻址。
use super::{Layout, Manifest, StorageResult, files, layout::OwnedFile};
use crate::{Error, TaskId, bt::Torrent};
use std::{
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
};

const HEADER: u64 = 8;

impl Manifest {
    pub(super) fn serialize_parts_dir<S: serde::Serializer>(
        dir: &Option<PathBuf>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let name = dir
            .as_deref()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .ok_or_else(|| serde::ser::Error::custom("无效的整片目录"))?;
        serializer.serialize_str(name)
    }

    pub(super) fn parts_hash(meta: &Torrent) -> Option<String> {
        meta.info_hash_v1()
            .map(hex::encode)
            .or_else(|| meta.info_hash_v2().map(hex::encode))
    }

    /// 重新绑定沙盒根目录。只允许任务自己的编号或已校验的种子哈希，不能越界访问其他任务。
    pub(super) fn resolve_parts_dir(
        &mut self,
        id: TaskId,
        root: &Path,
        meta: Option<&Torrent>,
    ) -> Result<(), Error> {
        let Some(dir) = &mut self.parts_dir else {
            return Ok(());
        };
        let name = dir
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::InvalidStore)?;
        if (dir != Path::new(name) && !Self::valid_parts_dir(dir))
            || (name != format!("{}-{}", id.0, id.1)
                && meta.and_then(Self::parts_hash).as_deref() != Some(name))
        {
            return Err(Error::InvalidStore);
        }
        *dir = root.join(name);
        Ok(())
    }

    pub(super) fn valid_parts_dir(dir: &Path) -> bool {
        dir.is_absolute()
            && dir
                .parent()
                .and_then(Path::file_name)
                .is_some_and(|n| n == ".parts")
            && dir
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    (matches!(name.len(), 40 | 64) && name.bytes().all(|c| c.is_ascii_hexdigit()))
                        || name.split_once('-').is_some_and(|(namespace, id)| {
                            namespace.parse::<i64>().is_ok() && id.parse::<i64>().is_ok()
                        })
                })
    }

    /// 只处理登记目录中的实际片号，不跟随链接、不递归删除其他文件。
    pub(crate) fn remove_parts(&self, root: &Path) -> Result<(), Error> {
        let Some(dir) = &self.parts_dir else {
            return Ok(());
        };
        if dir.parent() != Some(root) || !Self::valid_parts_dir(dir) {
            return Err(Error::InvalidStore);
        }
        let Some(meta) = files::metadata(dir)? else {
            return Ok(());
        };
        if !meta.is_dir() || dir.canonicalize().storage("resolve_parts", dir)? != *dir {
            return Err(Error::FileChanged);
        }
        let parts = Parts::new(self);
        for (index, _) in parts.crossings {
            let file = OwnedFile {
                path: dir.join(index.to_string()),
            };
            file.remove_entry()?;
        }
        match fs::remove_dir(dir) {
            Ok(()) => files::sync_parent(dir),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                ) =>
            {
                Ok(())
            }
            Err(e) => Err(e).storage("remove_parts", dir),
        }
    }

    /// 按相邻非空真实文件枚举交界的片号，以及交界任意一侧是否被选中。
    /// 同一片可有多个交界。物理记录的边界只取决于原始布局，改选只影响授权。
    pub(super) fn crossings(&self) -> impl Iterator<Item = (u32, bool)> {
        let size = match self.layout {
            Layout::Torrent { piece_length, .. } => Some(u64::from(piece_length)),
            _ => None,
        };
        let mut last = None;
        self.parts.iter().filter_map(move |part| {
            let size = size?;
            if part.span.is_empty() || !(part.selected || part.skipped) {
                return None;
            }
            let first = part.span.start / size;
            let (end, selected) = last.replace(((part.span.end - 1) / size, part.selected))?;
            (first == end).then_some((first as u32, part.selected || selected))
        })
    }

    /// 尚未选择交界片也登记目录，首次写入时再创建。旧单体文件沿用原有路径。
    pub(super) fn set_parts_dir(
        &mut self,
        id: TaskId,
        root: &Path,
        infohash: Option<&str>,
    ) -> Result<(), Error> {
        if self.parts_dir.is_some()
            || self.cross_file.is_some()
            || self.crossings().next().is_none()
        {
            return Ok(());
        }
        let name = infohash.map_or_else(|| format!("{}-{}", id.0, id.1), str::to_owned);
        let dir = root.join(name);
        if dir.parent() != Some(root) || !Self::valid_parts_dir(&dir) {
            return Err(Error::InvalidInput);
        }
        self.parts_dir = Some(dir);
        Ok(())
    }
}

/// 原始片号按升序排列，仅用于检查布局和定位内存索引，不决定物理顺序。
#[derive(Default)]
pub(super) struct Parts {
    crossings: Vec<(u32, bool)>,
    size: u64,
    length: u64,
}

#[derive(Clone, Copy)]
pub(super) struct Record {
    pub index: u32,
    pub len: u32,
    entry: usize,
    pub begin: u64,
}

impl Record {
    fn header(self) -> [u8; 8] {
        let mut bytes = [0; 8];
        bytes[..4].copy_from_slice(&self.index.to_be_bytes());
        bytes[4..].copy_from_slice(&self.len.to_be_bytes());
        bytes
    }
}

impl Parts {
    pub fn active_indices(&self) -> impl Iterator<Item = u32> + '_ {
        self.crossings
            .iter()
            .filter_map(|&(index, active)| active.then_some(index))
    }

    pub fn new(manifest: &Manifest) -> Self {
        let Layout::Torrent { piece_length, .. } = manifest.layout else {
            return Self::default();
        };
        let mut crossings = Vec::new();
        for (index, selected) in manifest.crossings() {
            if let Some((last, active)) = crossings.last_mut()
                && *last == index
            {
                *active |= selected;
            } else {
                crossings.push((index, selected));
            }
        }
        Self {
            crossings,
            size: u64::from(piece_length),
            length: manifest.length,
        }
    }

    fn by_index(&self, index: u32) -> Option<Record> {
        let entry = self
            .crossings
            .binary_search_by_key(&index, |&(id, _)| id)
            .ok()?;
        let start = u64::from(index) * self.size;
        let len = (self.length - start).min(self.size) as u32;
        Some(Record {
            index,
            len,
            entry,
            begin: 0,
        })
    }

    pub fn record(&self, range: &Range<u64>) -> Result<Option<Record>, Error> {
        if self.crossings.is_empty() {
            return Ok(None);
        }
        if range.is_empty()
            || range.end > self.length
            || range.start / self.size != (range.end - 1) / self.size
        {
            return Err(Error::InvalidInput);
        }
        let index = u32::try_from(range.start / self.size).map_err(|_| Error::InvalidInput)?;
        Ok(self
            .by_index(index)
            .filter(|r| self.crossings[r.entry].1)
            .map(|r| Record {
                begin: range.start % self.size,
                ..r
            }))
    }

    pub fn check_unit(&self, range: &Range<u64>) -> Result<(), Error> {
        if self.size != 0
            && (!range.start.is_multiple_of(self.size)
                || range.end != range.start.saturating_add(self.size).min(self.length))
        {
            return Err(Error::NotVerified);
        }
        Ok(())
    }

    // 旧布局只扫描记录头，按已提交的进度定位整片。
    pub fn load(&self, file: &OwnedFile, length: u64) -> Result<Records, Error> {
        let mut records = Records {
            offsets: vec![0; self.crossings.len()],
            end: 0,
        };
        if length == 0 {
            return Ok(records);
        }
        let mut reader = file.open_at(0, false)?;
        let mut header = [0; 8];
        for _ in 0..self.crossings.len() {
            let pos = records.end;
            if length - pos < HEADER {
                break;
            }
            reader
                .seek(SeekFrom::Start(pos))
                .storage_at("seek_parts", &file.path, pos, 0)?;
            reader.read_exact(&mut header).storage_at(
                "read_parts_header",
                &file.path,
                pos,
                HEADER,
            )?;
            let index = u32::from_be_bytes(header[..4].try_into().unwrap());
            let len = u32::from_be_bytes(header[4..].try_into().unwrap());
            let Some(record) = self.by_index(index) else {
                break;
            };
            if record.len != len
                || u64::from(len) > length - pos - HEADER
                || records.offsets[record.entry] != 0
            {
                break;
            }
            records.offsets[record.entry] = pos + HEADER;
            records.end = pos + HEADER + u64::from(len);
        }
        if records.end != length {
            // 断尾或坏头之后没有可信边界。此时保留原文件，下一次追加才截去异常尾部。
            super::diagnostics::report(
                "scan_parts",
                &file.path,
                &io::ErrorKind::InvalidData.into(),
                Some((records.end, length - records.end)),
                false,
            );
        }
        Ok(records)
    }
}

/// 与任务的磁盘账本共用一把锁。0 表示未分配，最早的正文从偏移 8 开始。
#[derive(Default)]
pub(super) struct Records {
    offsets: Vec<u64>,
    end: u64,
}

impl Records {
    pub fn offset(&self, record: Record) -> Result<u64, Error> {
        let base = self.offsets[record.entry];
        if base == 0 {
            return Err(Error::NotVerified);
        }
        base.checked_add(record.begin).ok_or(Error::InvalidStore)
    }

    pub fn write(&mut self, file: &OwnedFile, record: Record, data: &[u8]) -> Result<(), Error> {
        let mut writer = if self.offsets[record.entry] == 0 {
            let base = self.end.checked_add(HEADER).ok_or(Error::InvalidInput)?;
            let next = base
                .checked_add(u64::from(record.len))
                .ok_or(Error::InvalidInput)?;
            let mut writer = file.open_at(self.end, true)?;
            if writer.metadata().storage("metadata", &file.path)?.len() > self.end {
                writer
                    .set_len(self.end)
                    .storage_at("truncate_parts", &file.path, self.end, 0)?;
            }
            writer.write_all(&record.header()).storage_at(
                "write_parts_header",
                &file.path,
                self.end,
                HEADER,
            )?;
            // 头写完后即保留整个片的地址范围，交错到达的块和短写重试复用同一记录。
            self.offsets[record.entry] = base;
            self.end = next;
            if record.begin != 0 {
                let pos = base + record.begin;
                writer
                    .seek(SeekFrom::Start(pos))
                    .storage_at("seek_parts", &file.path, pos, 0)?;
            }
            writer
        } else {
            file.open_at(self.offset(record)?, true)?
        };
        writer.write_all(data).storage_at(
            "write_parts",
            &file.path,
            self.offset(record)?,
            data.len() as u64,
        )
    }
}
