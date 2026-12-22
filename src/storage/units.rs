//! 管理文件与单文件断点共用数据库事务、操作编号和删除语义。
use super::{
    Database, Layout, Managed, Manifest, RecoveredTask, RecoveryError, TaskState, Unit,
    database::{decode, encode},
    directories::Cleanup,
    layout::OwnedFile,
};
use crate::{Error, TaskId, controller::OperationId};
use rusqlite::{OptionalExtension, params};
use std::{ops::Range, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LayoutCheck {
    Snapshot,
    Removing,
    Resume,
    Repair,
}

impl Database {
    // 一个文件只保存一份完整哈希集。后续来源只能确认同一组摘要，不得覆盖已提交证据。
    pub fn ed2k_hashes(
        &mut self,
        id: TaskId,
        hashes: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        if let Some(data) = hashes {
            let rows = self.conn.execute(
                "INSERT INTO ed2k_sets(task,hashes) VALUES(?1,?2)
                 ON CONFLICT(task) DO UPDATE SET hashes=excluded.hashes
                 WHERE ed2k_sets.hashes=excluded.hashes",
                params![id.1, data],
            )?;
            if rows == 0 {
                return Err(Error::Conflict);
            }
            return Ok(Some(data));
        }
        Ok(self
            .conn
            .query_row(
                "SELECT hashes FROM ed2k_sets WHERE task=?1",
                [id.1],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn create_layout(
        &mut self,
        op: OperationId,
        id: TaskId,
        layout: Layout,
        key: &crate::TaskKey,
        binding: Option<String>,
    ) -> Result<Managed, Error> {
        let protocol = key.protocol;
        if op.0 != self.namespace {
            return Err(Error::InvalidStore);
        }
        let staged = self
            .conn
            .query_row(
                "SELECT manifest FROM staged_layouts WHERE operation=?1",
                [op.1],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        let manifest = if let Some(raw) = staged {
            let manifest: Manifest = decode(raw)?;
            manifest.validate(protocol)?;
            if manifest.layout != layout
                || manifest.bt_binding != binding
                || (matches!(layout, super::Layout::Torrent { .. })
                    && manifest.revision != Some(op))
            {
                return Err(Error::InvalidStore);
            }
            // 任务尚未发布，任何已有正文都不能由这次建档认领。
            for file in manifest.files() {
                self.free_path(&file.path)?;
                if !file.is_empty()? {
                    return Err(Error::FileChanged);
                }
            }
            manifest
        } else {
            let mut manifest =
                Manifest::create(layout, protocol, id, |path| self.check_new_output(path))?;
            manifest.bt_binding = binding;
            if protocol == crate::Protocol::Bt {
                manifest.revision = Some(op);
            }
            let staged = self.conn.execute(
                "INSERT INTO staged_layouts(operation,manifest) VALUES(?1,?2)",
                params![op.1, encode(&manifest)?],
            );
            if let Err(error) = staged {
                for file in manifest.files() {
                    let _ = file.unlink_empty();
                }
                return Err(error.into());
            }
            manifest
        };
        Managed::new(manifest, key)
    }

    pub fn free_path(&self, path: &std::path::Path) -> Result<(), Error> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM files WHERE path=?1) OR
                    EXISTS(SELECT 1 FROM layout_claims WHERE path=?1)",
        )?;
        let used: bool = stmt.query_row([path.to_str().ok_or(Error::InvalidInput)?], |row| {
            row.get(0)
        })?;
        if used {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub fn store_unit(&mut self, id: TaskId, unit: Unit) -> Result<(), Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let written = self.conn.execute(
            "INSERT INTO units(task,start,proof) VALUES(?1,?2,?3)
             ON CONFLICT(task,start) DO UPDATE SET proof=excluded.proof
             WHERE units.proof=excluded.proof",
            params![id.1, unit.range.start.to_be_bytes(), encode(&unit)?],
        )?;
        if written == 0 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub fn units(&self, id: TaskId) -> Result<Vec<Unit>, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let mut stmt = self
            .conn
            .prepare("SELECT start,proof FROM units WHERE task=?1 ORDER BY start")?;
        let mut rows = stmt.query([id.1])?;
        let mut units = Vec::new();
        while let Some(row) = rows.next()? {
            let unit: Unit = decode(row.get(1)?)?;
            if unit.range.start != u64::from_be_bytes(row.get(0)?) {
                return Err(Error::InvalidStore);
            }
            units.push(unit);
        }
        Ok(units)
    }

    // 任务清单和独立的文件归属索引须一致，不能凭一方的路径发放分享权或清理文件。
    pub(super) fn validate_claims(&self, id: TaskId, manifest: &Manifest) -> Result<(), Error> {
        if let Some(file) = manifest.single() {
            let path = self.file(id)?.ok_or(Error::InvalidStore)?;
            if file.path != path {
                return Err(Error::InvalidStore);
            }
            return Ok(());
        }
        let mut claims = self
            .conn
            .prepare_cached("SELECT path FROM layout_claims WHERE task=?1")?
            .query_map([id.1], |row| row.get::<_, String>(0))?
            .collect::<Result<std::collections::HashSet<_>, _>>()?;
        for file in manifest.claims() {
            let path = file.path.to_str().ok_or(Error::InvalidStore)?;
            if !claims.remove(path) {
                return Err(Error::InvalidStore);
            }
        }
        if !claims.is_empty() {
            return Err(Error::InvalidStore);
        }
        Ok(())
    }

    /// 仅实际读写或上传保护发现变化时才复核正文。正常启动和继续只恢复已提交记录。
    pub(crate) fn repair_layout(&mut self, state: TaskState) -> Result<RecoveredTask, Error> {
        self.reload_layout(state, LayoutCheck::Repair)
    }

    pub(crate) fn resume_layout(&mut self, state: TaskState) -> Result<RecoveredTask, Error> {
        self.reload_layout(state, LayoutCheck::Resume)
    }

    fn reload_layout(
        &mut self,
        mut state: TaskState,
        mode: LayoutCheck,
    ) -> Result<RecoveredTask, Error> {
        let (ranges, disk, blocked) = match self.check_layout(&mut state, mode) {
            Ok((ranges, disk)) => (ranges, disk, None),
            Err(RecoveryError::Fatal(error)) => return Err(error),
            Err(RecoveryError::Blocked(reason)) => (
                Vec::new(),
                Managed::detached(state.manifest.clone().ok_or(Error::InvalidStore)?),
                // 读写或上传时已发现文件变化，不能靠重新挂载跳过正文复核。
                Some(if mode == LayoutCheck::Repair {
                    super::RecoveryBlock::Output
                } else {
                    reason
                }),
            ),
        };
        Ok(RecoveredTask {
            state,
            ranges,
            managed: Some(Arc::new(disk)),
            blocked,
        })
    }

    pub(super) fn check_layout(
        &mut self,
        state: &mut TaskState,
        mode: LayoutCheck,
    ) -> Result<(Vec<Range<u64>>, Managed), RecoveryError> {
        let skip = mode == LayoutCheck::Removing;
        let snapshot = mode == LayoutCheck::Snapshot;
        let resume = snapshot || mode == LayoutCheck::Resume;
        let manifest = state.manifest.clone().ok_or(Error::InvalidStore)?;
        self.validate_claims(state.id, &manifest)?;
        manifest.validate(state.key.protocol)?;
        if (matches!(manifest.layout, super::Layout::Torrent { .. })
            && !manifest
                .revision
                .is_some_and(|revision| revision.0 == state.id.0 && revision.1 >= state.id.1))
            || manifest.length != state.size
            || (state.http_length.is_some() && !manifest.stream())
            || state
                .stream_end
                .zip(state.http_length)
                .is_some_and(|(end, n)| end.length != n)
            || (state.stream_end.is_some() && !manifest.stream())
            || (!skip && manifest.stream() && state.stream_end.is_some() != state.completed)
        {
            return Err(Error::InvalidStore.into());
        }
        if !skip && !snapshot {
            self.reset_missing(state, &manifest)?;
        }
        let disk = if skip {
            Managed::detached(manifest)
        } else {
            match Managed::open(manifest.clone(), &state.key, mode) {
                Ok(disk) => disk,
                Err(Error::FileChanged) => Managed::detached(manifest),
                Err(e) => return Err(RecoveryError::output(e)),
            }
        };
        let mut ranges = Vec::new();
        let mut invalid = Vec::new();
        let was_completed = state.completed;
        let restore = |unit: &Unit| {
            if resume {
                disk.restore_unit(state.key.protocol, unit)
            } else {
                disk.verify(state.key.protocol, unit, true)
            }
        };
        if !skip && !disk.revoked() {
            if disk.manifest.stream() {
                if let Some(end) = state.stream_end {
                    let result = if resume {
                        disk.restore_stream(end)
                    } else {
                        disk.finish(Some(end)).map(|_| ())
                    };
                    match result {
                        Ok(_) => {
                            if end.length > 0 {
                                ranges.push(0..end.length);
                            }
                        }
                        Err(Error::FileChanged) => {
                            state.completed = false;
                            state.stream_end = None;
                        }
                        Err(e) => return Err(RecoveryError::output(e)),
                    }
                }
                // HTTP 只恢复从零开始、表示一致的连续可靠前缀。缺口之后的证据一并作废。
                if !state.completed
                    && let Some(length) = state.http_length
                {
                    let mut prefix = 0;
                    for unit in self.units(state.id)? {
                        if unit.range.start != prefix || unit.range.end >= length {
                            break;
                        }
                        match restore(&unit) {
                            Ok(()) => {
                                prefix = unit.range.end;
                                ranges.push(unit.range);
                            }
                            Err(Error::NotVerified | Error::FileChanged | Error::Conflict) => break,
                            Err(e) => return Err(RecoveryError::output(e)),
                        }
                    }
                    if !snapshot {
                        self.conn.execute(
                            "DELETE FROM units WHERE task=?1 AND start>=?2",
                            params![state.id.1, prefix.to_be_bytes()],
                        )?;
                    }
                }
            } else {
                for unit in self.units(state.id)? {
                    match restore(&unit) {
                        Ok(()) => ranges.push(unit.range),
                        Err(Error::FileChanged) if disk.revoked() => break,
                        Err(Error::NotVerified | Error::FileChanged) => {
                            invalid.push(unit.range.start);
                        }
                        Err(e) => return Err(RecoveryError::output(e)),
                    }
                }
                if !resume && state.completed && invalid.is_empty() {
                    match disk.finish(None) {
                        Ok(_) => {}
                        Err(Error::FileChanged | Error::NotVerified) => state.completed = false,
                        Err(error) => return Err(RecoveryError::output(error)),
                    }
                }
            }
        }
        if snapshot {
            return Ok((ranges, disk));
        }
        if !skip && disk.revoked() {
            // 逐片复核中途发生替换时，本次已经通过的前缀也不能恢复授权。
            ranges.clear();
            state.completed = false;
            state.stream_end = None;
            self.revoke(state)?;
        } else if !skip && ((was_completed && !state.completed) || !invalid.is_empty()) {
            // 全部复核结束再统一撤销失效片。后续文件的临时读写故障不会消耗前面
            // 各片的原始证据，也不会在查询期间长时间占有写事务。
            state.completed = false;
            let tx = self.conn.transaction()?;
            if !invalid.is_empty() {
                let mut remove = tx.prepare("DELETE FROM units WHERE task=?1 AND start=?2")?;
                for start in invalid {
                    remove.execute(params![state.id.1, start.to_be_bytes()])?;
                }
            }
            Self::write_tasks(&tx, std::slice::from_ref(state))?;
            tx.commit()?;
        }
        Ok((ranges, disk))
    }

    // 先核对整份清单。控制器持久化清理意图后，后台作业再逐项复核和删除。
    // 崩溃时若只删掉部分文件，下一次按同一份清单继续，缺失文件视为已处理。
    pub fn cleanup(&self, state: &TaskState) -> Result<Cleanup, Error> {
        if !state.purging || state.id.0 != self.namespace {
            return Err(Error::InvalidInput);
        }
        let files = if let Some(manifest) = &state.manifest {
            self.validate_claims(state.id, manifest)?;
            manifest.claims().cloned().collect::<Vec<_>>()
        } else if let Some(path) = self.file(state.id)? {
            vec![OwnedFile { path }]
        } else {
            Vec::new()
        };
        Cleanup::plan(&self.conn, state.id, files)
    }

    pub fn revoke(&mut self, task: &TaskState) -> Result<(), Error> {
        if task.manifest.is_none() {
            return self.invalidate_file(task.id);
        }
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM units WHERE task=?1", [task.id.1])?;
        tx.execute(
            "UPDATE tasks SET state=?1 WHERE id=?2",
            params![encode(task)?, task.id.1],
        )?;
        tx.commit()?;
        Ok(())
    }
}
