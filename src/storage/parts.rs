//! 跨文件片以原始片号标识，按首次写入顺序分配记录。正文偏移只在内存中缓存。
use super::{Layout, Manifest, RecoveryError, StorageResult, layout::OwnedFile};
use crate::{Error, TaskId};
use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::Path,
};

const HEADER: u64 = 8;

impl Manifest {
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

    pub(super) fn create_parts(
        &self,
        id: TaskId,
        check: impl Fn(&Path) -> Result<(), Error>,
    ) -> Result<OwnedFile, RecoveryError> {
        let parent = self
            .parts
            .iter()
            .find_map(|p| p.file.as_ref())
            .and_then(|f| f.path.parent())
            .ok_or(Error::InvalidInput)?;
        // 内部整片文件按任务编号命名，独立于用户文件的重名规则。
        let stem = format!(".{}-{}", id.0, id.1);
        OwnedFile::numbered(
            |index| {
                let name = if index == 0 {
                    format!("{stem}.parts")
                } else {
                    format!("{stem} ({index}).parts")
                };
                Ok(parent.join(name))
            },
            check,
        )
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
    index: u32,
    len: u32,
    entry: usize,
    begin: u64,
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

    // 只扫描头部，实际可用性由 units 中的证据和正文复验决定。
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
