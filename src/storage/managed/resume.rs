//! 只恢复已提交的进度。BT 每片只保留一个完成位。
use super::*;

/// 种子本身已含所有协议摘要。只在上传、查询或切换文件时临时还原 Unit。
pub(super) struct PieceMap {
    pub(super) meta: Arc<Torrent>,
    sealed: Vec<u8>,
}

impl PieceMap {
    pub(super) fn new(meta: Arc<Torrent>, length: u64) -> Result<Self, Error> {
        let count = length.div_ceil(u64::from(meta.piece_length()));
        let count = u32::try_from(count).map_err(|_| Error::InvalidStore)?;
        if (count != 0 && meta.span(count - 1).is_err()) || meta.span(count).is_ok() {
            return Err(Error::InvalidStore);
        }
        Ok(Self {
            meta,
            sealed: vec![0; (count as usize).div_ceil(8)],
        })
    }

    fn index(&self, offset: u64) -> usize {
        (offset / u64::from(self.meta.piece_length())) as usize
    }

    fn contains(&self, i: usize) -> bool {
        self.sealed
            .get(i / 8)
            .is_some_and(|g| *g & (0x80 >> (i % 8)) != 0)
    }

    pub(super) fn unit(&self, i: usize) -> Result<Unit, Error> {
        Unit::from_torrent(&self.meta, i)
    }

    pub(super) fn matches(&self, unit: &Unit) -> Result<bool, Error> {
        Ok(self.unit(self.index(unit.range.start))? == *unit)
    }
}

impl Ledger {
    /// 没有种子元数据的底层布局和其他协议仍由调用方提供各自的证据。
    pub(super) fn seal(&mut self, unit: &Unit) -> Result<(), Error> {
        if let Some(pieces) = &mut self.pieces {
            let i = pieces.index(unit.range.start);
            let byte = pieces.sealed.get_mut(i / 8).ok_or(Error::InvalidStore)?;
            *byte |= 0x80 >> (i % 8);
        } else {
            self.sealed.insert(unit.range.start, unit.clone());
        }
        Ok(())
    }

    pub(super) fn overlaps(&self, range: &Range<u64>) -> bool {
        if let Some(pieces) = &self.pieces {
            return (pieces.index(range.start)..=pieces.index(range.end - 1))
                .any(|i| pieces.contains(i));
        }
        self.sealed
            .range(..range.end)
            .next_back()
            .is_some_and(|(_, u)| u.range.end > range.start)
    }

    pub(super) fn covering(&self, offset: u64) -> Result<Option<Unit>, Error> {
        if let Some(pieces) = &self.pieces {
            let i = pieces.index(offset);
            if !pieces.contains(i) {
                return Ok(None);
            }
            let unit = pieces.unit(i)?;
            return Ok(unit.range.contains(&offset).then_some(unit));
        }
        Ok(self
            .sealed
            .range(..=offset)
            .next_back()
            .filter(|(_, u)| u.range.end > offset)
            .map(|(_, u)| u.clone()))
    }
}

impl Managed {
    /// 尚未调度的快照只返回已接纳的断点。运行中必须读已提交记录，不能暴露待提交的封存片。
    pub(crate) fn snapshot_units(&self) -> Result<Option<crate::storage::RestoredUnits>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if !self.snapshot {
            return Ok(None);
        }
        if let Some(pieces) = &state.pieces {
            let bitmap = pieces.sealed.clone();
            let meta = Arc::clone(&pieces.meta);
            let verified = crate::storage::progress::indices(bitmap.into_iter());
            return Ok(Some(Box::new(
                verified.map(move |i| Unit::from_torrent(&meta, i)),
            )));
        }
        let units: Vec<_> = state.sealed.values().cloned().collect();
        Ok(Some(Box::new(units.into_iter().map(Ok))))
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

    /// 恢复已提交的完整 P2P 单元，HTTP 由 restore_http 单独处理。文件缺失已经在补建之前处理。
    pub(in crate::storage) fn restore_unit(
        &self,
        protocol: Protocol,
        unit: &Unit,
    ) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.validate_unit(&mut state, protocol, unit, true)?;
        if self.manifest.stream() {
            state.stream_bytes = unit.range.end;
        }
        self.record_write(&mut state, unit.range.clone());
        state.seal(unit)
    }
}
