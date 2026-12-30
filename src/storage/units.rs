//! 创建托管布局，按已提交的位图或 HTTP 前缀恢复进度，并清理本任务占用的路径。
use super::{
    Database, Layout, Managed, Manifest, RecoveredTask, RecoveryError, TaskState, Unit,
    database::encode, directories::Cleanup, layout::OwnedFile,
};
use crate::{Error, TaskId, controller::OperationId};
use rusqlite::{OptionalExtension, params};
use std::{ops::Range, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LayoutCheck {
    Snapshot,
    Removing,
    Resume,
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
                "INSERT INTO task_metadata(task,hashes) VALUES(?1,?2)
                 ON CONFLICT(task) DO UPDATE SET hashes=excluded.hashes
                 WHERE task_metadata.hashes=excluded.hashes",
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
                "SELECT hashes FROM task_metadata WHERE task=?1",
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
        let fingerprint = binding.as_ref().unwrap_or(&key.fingerprint);
        let meta = if matches!(layout, Layout::Torrent { .. }) {
            // 新导入的种子尚未提交，磁链则按已验证的种子指纹查找元数据。
            let raw = if let Some(import) = self.pending.get(&op.1).and_then(|p| p.import.as_ref())
            {
                Some(Arc::clone(&import.exchange.bytes))
            } else {
                self.conn
                    .query_row(
                        "SELECT exchange FROM task_metadata WHERE fingerprint=?1",
                        [fingerprint],
                        |row| row.get::<_, Vec<u8>>(0).map(Arc::from),
                    )
                    .optional()?
            };
            raw.map(|raw| {
                crate::bt::Torrent::decode_bound(&raw, fingerprint)
                    .map(Arc::new)
                    .map_err(|_| Error::InvalidStore)
            })
            .transpose()?
        } else {
            None
        };
        let mut infohash = None;
        if let Some(meta) = &meta {
            if meta.fingerprint() != *fingerprint {
                return Err(Error::InvalidStore);
            }
            // 同一资源有多个有效目标时，后建的任务必须拥有独立的暂存区。
            let occupied = self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_metadata m ON m.id=t.metadata_id
                 WHERE m.fingerprint=?1 AND t.id<>?2)",
                params![fingerprint, id.1],
                |row| row.get::<_, bool>(0),
            )?;
            if !occupied {
                infohash = Manifest::parts_hash(meta);
            }
        }
        let mut manifest = Manifest::create(
            layout,
            protocol,
            id,
            &self.parts_root,
            infohash.as_deref(),
            |path| self.check_new_output(path),
        )?;
        manifest.bt_binding = binding;
        if protocol == crate::Protocol::Bt {
            manifest.revision = Some(op);
        }
        let disk = Managed::open(manifest, key, LayoutCheck::Resume, meta)?;
        disk.reuse_parts()?;
        Ok(disk)
    }

    pub fn free_path(&self, path: &std::path::Path) -> Result<(), Error> {
        // 任务输出和改选都不允许占用内部整片目录。
        if path.starts_with(&self.parts_root) {
            return Err(Error::Blocked);
        }
        let mut stmt = self
            .conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM task_files WHERE path=?1)")?;
        let used: bool = stmt.query_row([path.to_str().ok_or(Error::InvalidInput)?], |row| {
            row.get(0)
        })?;
        if used {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(crate) fn remove_parts(&self, manifest: &Manifest) -> Result<(), Error> {
        manifest.remove_parts(&self.parts_root)
    }

    fn file(&self, id: TaskId) -> Result<Option<std::path::PathBuf>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT path FROM task_files WHERE task=?1 AND file_index=0 AND path IS NOT NULL",
                [id.1],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .map(Into::into))
    }

    /// 启动或继续下载时按输出文件是否存在修正进度。
    pub(crate) fn resume_layout(&mut self, mut state: TaskState) -> Result<RecoveredTask, Error> {
        let (ranges, disk, blocked) = match self.check_layout(&mut state, LayoutCheck::Resume) {
            Ok((ranges, disk)) => (ranges, disk, None),
            Err(RecoveryError::Fatal(error)) => return Err(error),
            Err(RecoveryError::Blocked(reason)) => (
                Vec::new(),
                Managed::detached(state.manifest.clone().ok_or(Error::InvalidStore)?),
                Some(reason),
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
        let manifest = state.manifest.as_mut().ok_or(Error::InvalidStore)?;
        let meta = if matches!(manifest.layout, Layout::Torrent { .. }) {
            Self::bt_torrent(&self.conn, state.id)?.map(Arc::new)
        } else {
            None
        };
        manifest.resolve_parts_dir(state.id, &self.parts_root, meta.as_deref())?;
        let manifest = manifest.clone();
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
        if skip {
            return Ok((Vec::new(), Managed::detached(manifest)));
        }
        if !snapshot {
            self.reset_missing(state, &manifest, meta.clone())?;
        }
        let disk = Managed::open(manifest, &state.key, mode, meta.clone())
            .map_err(RecoveryError::output)?;
        let mut ranges = Vec::new();
        let mut invalid = Vec::new();
        let restore = |unit: &Unit| disk.restore_unit(state.key.protocol, unit);
        if disk.manifest.stream() {
            if let Some(length) = state.http_length
                && let Some(mut layout) = self.load_http(state.id, length)?
            {
                if state.completed {
                    for piece in &mut layout.pieces {
                        piece.next = piece.end;
                    }
                }
                ranges.extend(layout.units().map(|u| u.range));
                disk.restore_http(layout)?;
            }
            if let Some(end) = state.stream_end {
                disk.restore_stream(end)?;
                if end.length > 0 && ranges.is_empty() {
                    ranges.push(0..end.length);
                }
            }
        } else {
            let layout = meta.map(|meta| (state.size, meta));
            for unit in self.restored_units(state.id, layout)? {
                let unit = unit?;
                match restore(&unit) {
                    Ok(()) => ranges.push(unit.range),
                    Err(Error::NotVerified | Error::FileChanged) => {
                        invalid.push(unit.range.start);
                    }
                    Err(e) => return Err(RecoveryError::output(e)),
                }
            }
        }
        if !snapshot && !invalid.is_empty() {
            // 仅撤销缺失的跨文件片，其他已提交片保留。
            state.completed = false;
            state.completed_at_ms = None;
            let tx = self.conn.transaction()?;
            Self::remove_progress(&tx, state.id, &invalid)?;
            Self::write_tasks(&tx, std::slice::from_ref(state))?;
            tx.commit()?;
        }
        Ok((ranges, disk))
    }

    // 清理前核对归属，文件删除不跨进程重放。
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
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE task_resume SET progress=NULL WHERE task=?1",
            [task.id.1],
        )?;
        tx.execute(
            "UPDATE tasks SET state=?1 WHERE id=?2",
            params![encode(task)?, task.id.1],
        )?;
        tx.commit()?;
        Ok(())
    }
}
