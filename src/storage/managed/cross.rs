//! 跨文件片始终以整片文件为准。校验后单向复制，上传和复核不访问输出正文。
use super::*;

impl Managed {
    pub(super) fn parts_file(&self) -> Result<&OwnedFile, Error> {
        self.manifest.cross_file.as_ref().ok_or(Error::InvalidStore)
    }

    pub(in crate::storage) fn compact_parts(
        &self,
        dest: &OwnedFile,
        units: &[Unit],
    ) -> Result<(), Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)?;
        self.cross
            .copy_committed(self.parts_file()?, dest, units, Some(&state.records))
    }

    fn write_padding(&self, state: &mut Ledger, offset: u64, data: &[u8]) -> Result<(), Error> {
        let file = self.parts_file()?;
        let mut writer = file.open_at(offset, true)?;
        let result =
            writer
                .write_all(data)
                .storage_at("write_parts", &file.path, offset, data.len() as u64);
        // 磁盘满时可能发生部分写入。允许在同一位置重试，但不登记已写区间。
        drop(writer);
        state.cross_version = Some(file.stamp()?);
        result
    }

    pub(super) fn fill_padding(
        &self,
        state: &mut Ledger,
        base: u64,
        range: &Range<u64>,
    ) -> Result<(), Error> {
        static ZERO: [u8; 16384] = [0; 16384];
        for (part, span) in self.manifest.slices(range.clone()) {
            if part.selected || part.skipped {
                continue;
            }
            let mut pos = span.start;
            while pos < span.end {
                let size = (span.end - pos).min(ZERO.len() as u64) as usize;
                self.write_padding(state, base + (pos - range.start), &ZERO[..size])?;
                pos += size as u64;
            }
        }
        Ok(())
    }

    // 调用前已验证整片。从同一条记录定位各输出范围，复核时只修复身份未变的托管文件。
    pub(super) fn project(
        &self,
        state: &mut Ledger,
        base: u64,
        range: &Range<u64>,
        recover: bool,
    ) -> Result<(), Error> {
        let parts = self.parts_file()?;
        let mut input = parts.open_at(base, false)?;
        let mut source = [0u8; 32 * 1024];
        let mut target = [0u8; 32 * 1024];
        let first = self
            .manifest
            .parts
            .partition_point(|p| p.span.end <= range.start);
        for (i, part) in self.manifest.parts.iter().enumerate().skip(first) {
            if part.span.start >= range.end {
                break;
            }
            let mut pos = part.span.start.max(range.start);
            let end = part.span.end.min(range.end);
            if !part.selected || pos >= end {
                continue;
            }
            let file = part.file.as_ref().ok_or(Error::InvalidStore)?;
            let mut output = file.open_at(pos - part.span.start, !recover)?;
            input
                .seek(SeekFrom::Start(base + (pos - range.start)))
                .storage_at("seek_parts", &parts.path, base + (pos - range.start), 0)?;
            let mut dirty = false;
            let result = (|| {
                while pos < end {
                    let n = (end - pos).min(source.len() as u64) as usize;
                    input.read_exact(&mut source[..n]).storage_at(
                        "read_parts",
                        &parts.path,
                        base + (pos - range.start),
                        n as u64,
                    )?;
                    let offset = pos - part.span.start;
                    let matches = if recover {
                        match output.read_exact(&mut target[..n]) {
                            Ok(()) => target[..n] == source[..n],
                            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => false,
                            Err(e) => {
                                return Err(e).storage_at(
                                    "read_output",
                                    &file.path,
                                    offset,
                                    n as u64,
                                );
                            }
                        }
                    } else {
                        false
                    };
                    if !matches {
                        if recover && !dirty {
                            output = file.open_at(offset, true)?;
                        }
                        output.seek(SeekFrom::Start(offset)).storage_at(
                            "seek_output",
                            &file.path,
                            offset,
                            0,
                        )?;
                        dirty = true;
                        output.write_all(&source[..n]).storage_at(
                            "write_output",
                            &file.path,
                            offset,
                            n as u64,
                        )?;
                        output.seek(SeekFrom::Start(offset)).storage_at(
                            "seek_output",
                            &file.path,
                            offset,
                            0,
                        )?;
                        output.read_exact(&mut target[..n]).storage_at(
                            "read_output",
                            &file.path,
                            offset,
                            n as u64,
                        )?;
                        if target[..n] != source[..n] {
                            return Err(std::io::ErrorKind::InvalidData.into()).storage_at(
                                "verify_output",
                                &file.path,
                                offset,
                                n as u64,
                            );
                        }
                    }
                    pos += n as u64;
                }
                if dirty {
                    output.sync_all().storage("sync_output", &file.path)?;
                }
                Ok(())
            })();
            drop(output);
            if dirty {
                state.versions[i] = Some(file.stamp()?);
            }
            result?;
        }
        Ok(())
    }
}
