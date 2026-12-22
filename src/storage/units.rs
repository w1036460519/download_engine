//! 管理文件与单文件断点共用数据库事务、操作编号和删除语义。
use super::{
    Database, Layout, Managed, Manifest, RecoveredTask, RecoveryError, StorageResult, TaskState,
    Unit,
    database::{decode, encode},
    layout::OwnedFile,
    retired::RetiredParts,
};
use crate::{Error, TaskId, controller::OperationId};
use rusqlite::{OptionalExtension, params};
use std::{ops::Range, sync::Arc};

/// 只在控制器撤销全部读写凭证后执行。慢文件系统上的删除不占用数据库连接。
pub(crate) struct Cleanup(Vec<OwnedFile>);

impl Cleanup {
    pub fn run(self) -> Result<(), Error> {
        for file in &self.0 {
            file.check()?;
        }
        for file in self.0 {
            file.unlink()?;
        }
        Ok(())
    }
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
            let mut manifest: Manifest = decode(raw)?;
            manifest.validate(protocol)?;
            if manifest.layout != layout || manifest.bt_binding != binding {
                return Err(Error::InvalidStore);
            }
            // 任务尚未发布，任何已有正文都不能由这次建档认领。
            for file in manifest.files() {
                self.free_path(&file.path)?;
                if !file.check()?
                    || file.path.metadata().storage("metadata", &file.path)?.len() != 0
                {
                    return Err(Error::FileChanged);
                }
            }
            manifest.indexed_parts = manifest.cross_file.is_some();
            manifest
        } else {
            let mut manifest = Manifest::create(layout, protocol, id, |path| self.free_path(path))?;
            manifest.bt_binding = binding;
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
            let (path, identity) = self.file(id)?.ok_or(Error::InvalidStore)?;
            if file.path != path || file.identity != identity {
                return Err(Error::InvalidStore);
            }
            return Ok(());
        }
        let mut claims = self
            .conn
            .prepare_cached("SELECT path,identity FROM layout_claims WHERE task=?1")?
            .query_map([id.1], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
        for file in manifest.claims() {
            let path = file.path.to_str().ok_or(Error::InvalidStore)?;
            if claims.remove(path).as_ref() != Some(&encode(&file.identity)?) {
                return Err(Error::InvalidStore);
            }
        }
        if !claims.is_empty() {
            return Err(Error::InvalidStore);
        }
        Ok(())
    }

    // 只有原布局和独立归属索引均已复核，才允许修复整片文件或缺失的输出。
    fn restore_parts(
        &mut self,
        state: &mut TaskState,
        manifest: &mut Manifest,
    ) -> Result<(), RecoveryError> {
        let id = state.id;
        let index = super::parts::Parts::new(manifest);
        let file = manifest.cross_file.as_ref().ok_or(Error::InvalidStore)?;
        let replace = match file.check() {
            Ok(present) => !present,
            Err(Error::FileChanged) => true,
            Err(e) => return Err(RecoveryError::output(e)),
        };
        // 先核对输出，绝不认领同名替换物。
        let mut missing = Vec::new();
        for (i, part) in manifest.parts.iter().enumerate() {
            if let Some(f) = &part.file {
                match f.check() {
                    Ok(true) => {}
                    Ok(false) => missing.push(i),
                    Err(Error::FileChanged) => return Ok(()),
                    Err(e) => return Err(RecoveryError::output(e)),
                }
            }
        }
        let legacy = (!replace && !manifest.indexed_parts).then(|| file.clone());
        let retired = legacy
            .as_ref()
            .map(|old| RetiredParts::capture(id, old))
            .transpose()
            .map_err(RecoveryError::output)?;
        if !replace && legacy.is_none() && missing.is_empty() {
            return Ok(());
        }
        let mut changed = Vec::new();
        let result = (|| {
            if replace || legacy.is_some() {
                let new = manifest.create_parts(id, |p| self.free_path(p))?;
                let old = manifest
                    .cross_file
                    .replace(new.clone())
                    .ok_or(Error::InvalidStore)?;
                changed.push((old, new));
                manifest.indexed_parts = true;
            }
            for i in &missing {
                let old = manifest.parts[*i]
                    .file
                    .as_mut()
                    .ok_or(Error::InvalidStore)?;
                if super::files::canonical(&old.path).map_err(RecoveryError::output)? != old.path {
                    return Err(Error::FileChanged.into());
                }
                let new = OwnedFile::create(old.path.clone()).map_err(RecoveryError::output)?;
                changed.push((std::mem::replace(old, new.clone()), new));
            }
            let units = self.units(id)?;
            if let Some(old) = &legacy {
                let new = manifest.cross_file.as_ref().ok_or(Error::InvalidStore)?;
                index
                    .copy_committed(old, new, &units, None)
                    .map_err(RecoveryError::output)?;
            }
            let tx = self.conn.transaction()?;
            for (old, new) in &changed {
                let n = tx.execute(
                    "UPDATE layout_claims SET path=?1,identity=?2 WHERE task=?3 AND path=?4 AND identity=?5",
                    params![new.path.to_str(), encode(&new.identity)?, id.1, old.path.to_str(), encode(&old.identity)?],
                )?;
                if n != 1 {
                    return Err(Error::InvalidStore.into());
                }
            }
            for unit in units {
                let cross = index.record(&unit.range)?.is_some();
                // 缺失文件按布局顺序收集。只查首个可能与该普通片相交的文件。
                let pos =
                    missing.partition_point(|&i| manifest.parts[i].span.end <= unit.range.start);
                let lost_output = missing
                    .get(pos)
                    .is_some_and(|&i| manifest.parts[i].span.start < unit.range.end);
                if (cross && replace) || (!cross && lost_output) {
                    tx.execute(
                        "DELETE FROM units WHERE task=?1 AND start=?2",
                        params![id.1, unit.range.start.to_be_bytes()],
                    )?;
                    state.completed = false;
                }
            }
            state.manifest = Some(manifest.clone());
            tx.execute(
                "UPDATE tasks SET state=?1 WHERE id=?2",
                params![encode(state)?, id.1],
            )?;
            let pending = retired.map(|item| item.enqueue(&tx)).transpose()?;
            tx.commit()?;
            self.clean_retired_parts(pending);
            Ok(())
        })();
        if result.is_err() {
            for (old, file) in changed {
                if legacy
                    .as_ref()
                    .is_some_and(|f| f.path == old.path && f.identity == old.identity)
                {
                    let _ = file.unlink();
                } else {
                    let _ = file.unlink_empty();
                }
            }
        }
        result
    }

    /// 运行期的文件替换仍由调用者处理失败。只有启动恢复允许隔离单个任务。
    pub(crate) fn repair_layout(&mut self, mut state: TaskState) -> Result<RecoveredTask, Error> {
        let (ranges, disk) = self.check_layout(&mut state, false)?;
        Ok(RecoveredTask {
            state,
            ranges,
            managed: Some(Arc::new(disk)),
            recovery_blocked: false,
        })
    }

    pub(super) fn check_layout(
        &mut self,
        state: &mut TaskState,
        skip: bool,
    ) -> Result<(Vec<Range<u64>>, Managed), RecoveryError> {
        let mut manifest = state.manifest.clone().ok_or(Error::InvalidStore)?;
        self.validate_claims(state.id, &manifest)?;
        manifest.validate(state.key.protocol)?;
        if manifest.length != state.size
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
        if !skip && manifest.cross_file.is_some() {
            self.restore_parts(state, &mut manifest)?;
        }
        let disk = if skip {
            Managed::detached(manifest)
        } else {
            match Managed::new(manifest.clone(), &state.key) {
                Ok(disk) => disk,
                Err(Error::FileChanged) => Managed::detached(manifest),
                Err(e) => return Err(RecoveryError::output(e)),
            }
        };
        let mut ranges = Vec::new();
        let mut invalid = Vec::new();
        if !skip && !disk.revoked() {
            if disk.manifest.stream() {
                if let Some(end) = state.stream_end {
                    match disk.finish(Some(end)) {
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
                        match disk.verify(state.key.protocol, &unit, true) {
                            Ok(()) => {
                                prefix = unit.range.end;
                                ranges.push(unit.range);
                            }
                            Err(Error::NotVerified | Error::FileChanged | Error::Conflict) => break,
                            Err(e) => return Err(RecoveryError::output(e)),
                        }
                    }
                    self.conn.execute(
                        "DELETE FROM units WHERE task=?1 AND start>=?2",
                        params![state.id.1, prefix.to_be_bytes()],
                    )?;
                }
            } else {
                for unit in self.units(state.id)? {
                    match disk.verify(state.key.protocol, &unit, true) {
                        Ok(()) => ranges.push(unit.range),
                        Err(Error::FileChanged) if disk.revoked() => break,
                        Err(Error::NotVerified | Error::FileChanged) => {
                            invalid.push(unit.range.start);
                        }
                        Err(e) => return Err(RecoveryError::output(e)),
                    }
                }
                if state.completed && invalid.is_empty() {
                    match disk.finish(None) {
                        Ok(_) => {}
                        Err(Error::FileChanged | Error::NotVerified) => state.completed = false,
                        Err(error) => return Err(RecoveryError::output(error)),
                    }
                }
            }
        }
        if !skip && disk.revoked() {
            // 逐片复核中途发生替换时，本次已经通过的前缀也不能恢复授权。
            ranges.clear();
            state.completed = false;
            state.stream_end = None;
            self.revoke(state)?;
        } else if !skip && (!state.completed || !invalid.is_empty()) {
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

    // 清理意图在进入这里前已持久化。先核对整份清单，再逐项复核和删除。
    // 崩溃时若只删掉部分文件，下一次按同一份清单继续，缺失文件视为已处理。
    pub fn cleanup_parts(&self, state: TaskState) -> Result<Cleanup, Error> {
        let manifest = state.manifest.ok_or(Error::InvalidStore)?;
        self.validate_claims(state.id, &manifest)?;
        Ok(Cleanup(manifest.cross_file.into_iter().collect()))
    }

    pub fn cleanup(&self, state: TaskState) -> Result<Cleanup, Error> {
        if !state.purging || state.id.0 != self.namespace {
            return Err(Error::InvalidInput);
        }
        let files = if let Some(manifest) = &state.manifest {
            self.validate_claims(state.id, manifest)?;
            manifest.files().cloned().collect::<Vec<_>>()
        } else if let Some((path, identity)) = self.file(state.id)? {
            vec![OwnedFile { path, identity }]
        } else {
            Vec::new()
        };
        Ok(Cleanup(files))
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
