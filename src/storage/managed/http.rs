//! HTTP 片内顺序写入，片间允许乱序。所有文件操作沿用任务写锁，查询不持有写锁。
use super::*;
use crate::http::HttpLayout;

impl Managed {
    pub(crate) fn http_layout(&self) -> Result<Option<HttpLayout>, Error> {
        Ok(self.http.lock().map_err(|_| Error::Storage)?.clone())
    }

    pub(crate) fn discard_http(&self) -> Result<(), Error> {
        *self.http.lock().map_err(|_| Error::Storage)? = None;
        Ok(())
    }

    /// 建立新表示时，控制器已先撤销旧断点。恢复只丢弃未刷盘的尾巴，不截短其他片。
    pub(crate) fn prepare_stream(
        &self,
        layout: Option<HttpLayout>,
        restart: bool,
        writers: &mut TaskWriters,
    ) -> Result<(), Error> {
        if !self.manifest.stream() {
            return Err(Error::InvalidInput);
        }
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if restart {
            self.manifest
                .files()
                .next()
                .ok_or(Error::InvalidStore)?
                .truncate_sync(0, writers)?;
        }
        self.install_http(&mut state, layout)
    }

    pub(crate) fn restore_http(&self, layout: HttpLayout) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.install_http(&mut state, Some(layout))
    }

    fn install_http(
        &self,
        state: &mut Ledger,
        mut layout: Option<HttpLayout>,
    ) -> Result<(), Error> {
        *state = Ledger::default();
        self.written.store(0, Ordering::Release);
        if let Some(plan) = &mut layout {
            for p in &mut plan.pieces {
                p.written = p.next;
                if p.next > p.start {
                    self.record_write(state, p.start..p.next);
                }
            }
        }
        *self.http.lock().map_err(|_| Error::Storage)? = layout;
        Ok(())
    }

    pub(super) fn http_write_index(&self, range: &Range<u64>) -> Result<Option<usize>, Error> {
        let layout = self.http.lock().map_err(|_| Error::Storage)?;
        let Some(layout) = layout.as_ref() else {
            return Ok(None);
        };
        let index = layout
            .pieces
            .iter()
            .position(|piece| piece.written == range.start && range.end <= piece.end)
            .ok_or(Error::Conflict)?;
        Ok(Some(index))
    }

    /// 每次只推进发起同步的片。末字节必须等响应正常收尾才有资格成为断点。
    pub(crate) fn sync_http_piece(
        &self,
        index: usize,
        finished: bool,
        writers: &mut TaskWriters,
    ) -> Result<bool, Error> {
        let piece = {
            let layout = self.http.lock().map_err(|_| Error::Storage)?;
            let Some(layout) = layout.as_ref() else {
                return Ok(false);
            };
            *layout.pieces.get(index).ok_or(Error::InvalidInput)?
        };
        if piece.next == piece.written || (!finished && piece.written == piece.end) {
            return Ok(false);
        }
        let file = self.manifest.files().next().ok_or(Error::InvalidStore)?;
        file.with_writer(writers, piece.written, |out| {
            out.sync_all().storage("sync", &file.path)
        })?;
        let mut layout = self.http.lock().map_err(|_| Error::Storage)?;
        layout.as_mut().ok_or(Error::Stale)?.pieces[index].next = piece.written;
        Ok(true)
    }
}
