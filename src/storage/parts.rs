//! 槽位只取决于种子文件顺序和选择。不能按当前已完成片数计算物理位置。
use super::{Layout, Manifest, layout::OwnedFile};
use crate::{Error, TaskId};
use std::{ops::Range, path::Path};

impl Manifest {
    pub(super) fn cross_index(&self) -> Vec<u32> {
        let Layout::Torrent { piece_length, .. } = self.layout else {
            return Vec::new();
        };
        let size = u64::from(piece_length);
        let mut ids = Vec::new();
        let mut last = None;
        // 仅考察相邻非空真实文件。若同片有多个文件，至少有一对包含选中项。
        for part in &self.parts {
            if part.span.is_empty() || !(part.selected || part.skipped) {
                continue;
            }
            let first = part.span.start / size;
            if let Some((end, selected)) = last
                && first == end
                && (part.selected || selected)
                && ids.last() != Some(&(first as u32))
            {
                ids.push(first as u32);
            }
            last = Some(((part.span.end - 1) / size, part.selected));
        }
        ids
    }

    pub(super) fn create_parts(
        &self,
        id: TaskId,
        check: impl Fn(&Path) -> Result<(), Error>,
    ) -> Result<OwnedFile, Error> {
        let parent = self
            .parts
            .iter()
            .find_map(|p| p.file.as_ref())
            .and_then(|f| f.path.parent())
            .ok_or(Error::InvalidInput)?;
        let path = parent.join(format!(".{}-{}.parts", id.0, id.1));
        OwnedFile::numbered(path, check)
    }
}

/// 片号数组只在内存中持有。末片按真实协议长度读写。
#[derive(Default)]
pub(super) struct Parts {
    pub ids: Vec<u32>,
    size: u64,
}

impl Parts {
    pub fn new(manifest: &Manifest) -> Self {
        let Layout::Torrent { piece_length, .. } = manifest.layout else {
            return Self::default();
        };
        Self {
            ids: manifest.cross_index(),
            size: u64::from(piece_length),
        }
    }

    pub fn offset(&self, range: &Range<u64>) -> Result<Option<u64>, Error> {
        if self.ids.is_empty() {
            return Ok(None);
        }
        if range.is_empty() || range.start / self.size != (range.end - 1) / self.size {
            return Err(Error::InvalidInput);
        }
        let id = u32::try_from(range.start / self.size).map_err(|_| Error::InvalidInput)?;
        Ok(self
            .ids
            .binary_search(&id)
            .ok()
            .map(|slot| slot as u64 * self.size + range.start % self.size))
    }

    pub fn check_unit(&self, range: &Range<u64>, end: u64) -> Result<(), Error> {
        if self.size != 0
            && (!range.start.is_multiple_of(self.size)
                || range.end != range.start.saturating_add(self.size).min(end))
        {
            return Err(Error::NotVerified);
        }
        Ok(())
    }
}
