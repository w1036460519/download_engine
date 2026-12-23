//! 跨文件片始终以整片文件为准。通过协议校验后再复制到选中的输出文件。
use super::*;
use crate::storage::trial::ensure_directory;

impl Managed {
    /// 同一资源换目录重新建档时没有可继承的位图。只尝试种子声明的交界片，校验成功才补写。
    pub(in crate::storage) fn reuse_parts(&self) -> Result<(), Error> {
        let Some(dir) = &self.manifest.parts_dir else {
            return Ok(());
        };
        if !files::occupied(dir)? {
            return Ok(());
        }
        for index in self.cross.active_indices() {
            let unit = {
                let state = self.ledger.lock().map_err(|_| Error::Storage)?;
                let Some(pieces) = &state.pieces else {
                    return Ok(());
                };
                pieces.unit(index as usize)?
            };
            match self.verify(Protocol::Bt, &unit, None) {
                Ok(()) | Err(Error::NotVerified) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// 仅在接入新布局时调用。普通下载仍由控制器逐片确认，不能把未提交的片发布给对端。
    pub(crate) fn reused_units(&self) -> Result<Vec<Unit>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        let Some(pieces) = &state.pieces else {
            return Ok(Vec::new());
        };
        let mut units = Vec::new();
        for &index in &state.piece_files {
            let offset = u64::from(index) * u64::from(pieces.meta.piece_length());
            if let Some(unit) = state.covering(offset)? {
                units.push(unit);
            }
        }
        Ok(units)
    }

    pub(in crate::storage) fn is_crossing(&self, range: &Range<u64>) -> Result<bool, Error> {
        Ok(self.cross.record(range)?.is_some())
    }

    /// 恢复已提交片时只确认文件是否存在于私有目录，不比较长度或修改时间。
    pub(super) fn restore_cross(&self, state: &mut Ledger, piece: Record) -> Result<(), Error> {
        let Some(dir) = &self.manifest.parts_dir else {
            return Ok(());
        };
        let file = OwnedFile {
            path: dir.join(piece.index.to_string()),
        };
        let Some(meta) = files::metadata(&file.path)? else {
            return Err(Error::NotVerified);
        };
        if meta.is_symlink() || files::canonical(&file.path)? != file.path {
            return Err(Error::FileChanged);
        }
        if !meta.is_file() {
            return Err(Error::NotVerified);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.nlink() != 1 {
                return Err(Error::FileChanged);
            }
        }
        state.piece_files.insert(piece.index);
        Ok(())
    }

    /// 新布局直接使用片内偏移，旧单体布局仍从记录头定位。
    pub(super) fn cross_source(
        &self,
        state: &Ledger,
        piece: Record,
    ) -> Result<(OwnedFile, u64), Error> {
        if let Some(dir) = &self.manifest.parts_dir {
            if !state.piece_files.contains(&piece.index) {
                return Err(Error::NotVerified);
            }
            let file = OwnedFile {
                path: dir.join(piece.index.to_string()),
            };
            return Ok((file, piece.begin));
        }
        let file = self
            .manifest
            .cross_file
            .as_ref()
            .ok_or(Error::InvalidStore)?;
        Ok((file.clone(), state.records.offset(piece)?))
    }

    pub(super) fn write_cross(
        &self,
        state: &mut Ledger,
        piece: Record,
        data: &[u8],
        writers: &mut TaskWriters,
    ) -> Result<(), Error> {
        if let Some(file) = &self.manifest.cross_file {
            return state.records.write(file, piece, data);
        }
        let dir = self
            .manifest
            .parts_dir
            .as_ref()
            .ok_or(Error::InvalidStore)?;
        let file = OwnedFile {
            path: dir.join(piece.index.to_string()),
        };
        let first = !state.piece_files.contains(&piece.index);
        if first {
            ensure_directory(dir.parent().ok_or(Error::InvalidStore)?)?;
            ensure_directory(dir)?;
            file.restore_missing()?;
        }
        file.with_prepared_writer(
            writers,
            piece.begin,
            |writer| {
                // 每次打开私有文件时检查硬链接，复用已打开的句柄无需再次检查。
                let meta = writer.metadata().storage("metadata", &file.path)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if meta.nlink() != 1 {
                        return Err(Error::FileChanged);
                    }
                }
                // 首次复用上次中断留下的暂存空间时，去掉片范围之外的旧尾部。
                if first && meta.len() > u64::from(piece.len) {
                    writer
                        .set_len(u64::from(piece.len))
                        .storage("truncate_parts", &file.path)?;
                }
                Ok(())
            },
            |writer| {
                writer.write_all(data).storage_at(
                    "write_parts",
                    &file.path,
                    piece.begin,
                    data.len() as u64,
                )
            },
        )?;
        if first {
            state.piece_files.insert(piece.index);
        }
        Ok(())
    }

    pub(super) fn fill_padding(
        &self,
        state: &mut Ledger,
        range: &Range<u64>,
        writers: &mut TaskWriters,
    ) -> Result<(), Error> {
        static ZERO: [u8; 16384] = [0; 16384];
        for (part, span) in self.manifest.slices(range.clone()) {
            if part.selected || part.skipped {
                continue;
            }
            let mut pos = span.start;
            while pos < span.end {
                let size = (span.end - pos).min(ZERO.len() as u64) as usize;
                let record = self
                    .cross
                    .record(&(pos..pos + size as u64))?
                    .ok_or(Error::InvalidStore)?;
                self.write_cross(state, record, &ZERO[..size], writers)?;
                pos += size as u64;
            }
        }
        Ok(())
    }

    /// 整片通过协议校验后，只把用户选择的区间写入输出文件。
    pub(super) fn project(
        &self,
        parts: &OwnedFile,
        base: u64,
        range: &Range<u64>,
        recover: bool,
    ) -> Result<(), Error> {
        let mut input = parts.open_at(base, false)?;
        let mut source = [0u8; 32 * 1024];
        let mut target = [0u8; 32 * 1024];
        for (part, span) in self.manifest.slices(range.clone()) {
            if !part.selected {
                continue;
            }
            let file = part.file.as_ref().ok_or(Error::InvalidStore)?;
            let mut pos = span.start;
            let mut output = file.open_at(pos - part.span.start, !recover)?;
            let start = base + (pos - range.start);
            input
                .seek(SeekFrom::Start(start))
                .storage_at("seek_parts", &parts.path, start, 0)?;
            let mut writable = !recover;
            while pos < span.end {
                let n = (span.end - pos).min(source.len() as u64) as usize;
                input.read_exact(&mut source[..n]).storage_at(
                    "read_parts",
                    &parts.path,
                    base + (pos - range.start),
                    n as u64,
                )?;
                let offset = pos - part.span.start;
                // 恢复时跳过已有的相同内容。发现首处差异后，从该处连续补写到区间末尾。
                if !writable {
                    match output.read_exact(&mut target[..n]) {
                        Ok(()) if target[..n] == source[..n] => {
                            pos += n as u64;
                            continue;
                        }
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
                        Err(e) => {
                            return Err(e).storage_at("read_output", &file.path, offset, n as u64);
                        }
                    }
                    output = file.open_at(offset, true)?;
                    writable = true;
                }
                output.write_all(&source[..n]).storage_at(
                    "write_output",
                    &file.path,
                    offset,
                    n as u64,
                )?;
                pos += n as u64;
            }
            if writable {
                output.sync_all().storage("sync_output", &file.path)?;
            }
        }
        Ok(())
    }
}
