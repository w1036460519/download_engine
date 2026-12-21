//! 跨文件片始终以整片文件为准。校验后单向复制，上传和复核不访问输出正文。
use super::*;

impl Managed {
    pub(super) fn slot_file(&self) -> Result<&OwnedFile, Error> {
        self.manifest.cross_file.as_ref().ok_or(Error::InvalidStore)
    }

    pub(super) fn write_slot(
        &self,
        state: &mut Ledger,
        offset: u64,
        data: &[u8],
    ) -> Result<(), Error> {
        let file = self.slot_file()?;
        let mut writer = file.open_at(offset, true)?;
        let result = writer.write_all(data);
        // 磁盘满时可能发生部分写入。允许在同一位置重试，但不登记已写区间。
        state.cross_version = Some(file.stamp()?);
        result.map_err(|_| Error::Storage)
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
                self.write_slot(state, base + (pos - range.start), &ZERO[..size])?;
                pos += size as u64;
            }
        }
        Ok(())
    }

    // 调用前已验证整片。从同一个槽定位各输出范围，复核时只修复身份未变的托管文件。
    pub(super) fn project(
        &self,
        state: &mut Ledger,
        base: u64,
        range: &Range<u64>,
        recover: bool,
    ) -> Result<(), Error> {
        let mut input = self.slot_file()?.open_at(base, false)?;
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
                .map_err(|_| Error::Storage)?;
            let mut dirty = false;
            while pos < end {
                let n = (end - pos).min(source.len() as u64) as usize;
                input
                    .read_exact(&mut source[..n])
                    .map_err(|_| Error::Storage)?;
                let offset = pos - part.span.start;
                let matches = if recover {
                    match output.read_exact(&mut target[..n]) {
                        Ok(()) => target[..n] == source[..n],
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => false,
                        Err(_) => return Err(Error::Storage),
                    }
                } else {
                    false
                };
                if !matches {
                    if recover && !dirty {
                        output = file.open_at(offset, true)?;
                    }
                    output
                        .seek(SeekFrom::Start(offset))
                        .map_err(|_| Error::Storage)?;
                    let result = output.write_all(&source[..n]);
                    state.versions[i] = Some(file.stamp()?);
                    result.map_err(|_| Error::Storage)?;
                    dirty = true;
                    output
                        .seek(SeekFrom::Start(offset))
                        .map_err(|_| Error::Storage)?;
                    output
                        .read_exact(&mut target[..n])
                        .map_err(|_| Error::Storage)?;
                    if target[..n] != source[..n] {
                        return Err(Error::Storage);
                    }
                }
                pos += n as u64;
            }
            if dirty {
                output.sync_all().map_err(|_| Error::Storage)?;
                state.versions[i] = Some(file.stamp()?);
            }
        }
        Ok(())
    }
}
