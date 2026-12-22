//! 快速恢复只重建内存账本。上传时按需核对真实内容，不把进度快照当成发送许可。
use super::*;

impl Managed {
    /// 尚未调度的快照只返回已接纳的断点。运行中必须读已提交记录，不能暴露待提交的封存片。
    pub(crate) fn snapshot_units(&self) -> Result<Option<Vec<Unit>>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        Ok(state.versions.is_empty().then(|| {
            state
                .sealed
                .values()
                .map(|entry| entry.unit.clone())
                .collect()
        }))
    }

    pub(in crate::storage) fn restore_stream(&self, end: StreamEnd) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        state.stream_bytes = end.length;
        state.stream_sealed = true;
        if end.length != 0 {
            self.record_write(&mut state, 0..end.length);
        }
        Ok(())
    }

    /// 仅接收已提交的连续 HTTP 前缀或完整的 P2P 单元。文件缺失已经在补建之前处理。
    pub(in crate::storage) fn restore_unit(
        &self,
        protocol: Protocol,
        unit: &Unit,
    ) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.validate_unit(&state, protocol, unit, true)?;
        if self.manifest.stream() {
            state.stream_bytes = unit.range.end;
        }
        self.record_write(&mut state, unit.range.clone());
        state.sealed.insert(
            unit.range.start,
            Sealed {
                unit: unit.clone(),
                check_before_upload: protocol != Protocol::Http,
            },
        );
        Ok(())
    }

    /// Peer 可能只请求一个 Block。完整 Piece/Part 验证通过后才允许返回其任意子区间。
    /// 一次只处理一个单元，复用固定大小的读取缓冲。同一版本后续只检查运行期文件状态。
    pub(super) fn check_upload(&self, state: &mut Ledger, range: &Range<u64>) -> Result<(), Error> {
        let mut cursor = range.start;
        while cursor < range.end {
            let (&start, sealed) = state
                .sealed
                .range(..=cursor)
                .next_back()
                .filter(|(_, s)| s.unit.range.end > cursor)
                .ok_or(Error::NotVerified)?;
            cursor = sealed.unit.range.end;
            if sealed.check_before_upload {
                match self.check_content(state, &sealed.unit, true) {
                    Ok(()) => {}
                    // 触发与运行时文件变化相同的撤权和位图修复，绝不返回错误正文。
                    Err(Error::NotVerified) => return Err(Error::FileChanged),
                    Err(error) => return Err(error),
                }
                state
                    .sealed
                    .get_mut(&start)
                    .ok_or(Error::InvalidStore)?
                    .check_before_upload = false;
            }
        }
        Ok(())
    }
}
