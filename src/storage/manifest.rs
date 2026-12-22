//! 文件清单只关联实例号。区间只要缺少本机内容摘要或协议证据，就不能在重启后复用。
use super::{
    Checkpoint, Database, Evidence, RecoveryError, StorageResult, Synced, TaskState,
    database::{decode, encode},
    files,
};
use crate::{Error, TaskId};
use rusqlite::{OptionalExtension, params};
use std::{
    ops::Range,
    path::{Path, PathBuf},
};

#[cfg(test)]
mod tests;

impl Database {
    pub fn invalidate_file(&mut self, id: TaskId) -> Result<(), Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        self.conn
            .execute("DELETE FROM files WHERE task=?1", [id.1])?;
        Ok(())
    }

    pub fn has_pending_move(&self, id: TaskId) -> Result<bool, Error> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_fs WHERE task=?1)",
            [id.1],
            |row| row.get(0),
        )?)
    }

    pub(super) fn file(&self, id: TaskId) -> Result<Option<PathBuf>, Error> {
        if self.namespace != id.0 {
            return Err(Error::Missing);
        }
        let path = self
            .conn
            .query_row("SELECT path FROM files WHERE task=?1", [id.1], |r| {
                r.get::<_, String>(0)
            })
            .optional()?;
        Ok(path.map(PathBuf::from))
    }

    pub fn checkpoints(&self, id: TaskId) -> Result<Vec<Checkpoint>, Error> {
        let Some(path) = self.file(id)? else {
            return Ok(Vec::new());
        };
        let mut stmt = self.conn.prepare(
            "SELECT start,stop,digest,evidence,version FROM checkpoints
            WHERE task=?1 ORDER BY start",
        )?;
        let mut rows = stmt.query([id.1])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            if row.get::<_, i32>(4)? != 1 {
                return Err(Error::InvalidStore);
            }
            result.push(Checkpoint {
                path: path.clone(),
                range: u64::from_be_bytes(row.get(0)?)..u64::from_be_bytes(row.get(1)?),
                sha256: row.get(2)?,
                evidence: decode(row.get(3)?)?,
            });
        }
        Ok(result)
    }

    pub fn checkpoint(&mut self, id: TaskId, synced: Synced) -> Result<(), Error> {
        let Synced { block } = synced;
        if self.namespace != id.0 {
            return Err(Error::Missing);
        }
        let path = block.path.to_str().ok_or(Error::InvalidInput)?;
        let evidence = encode(&block.evidence)?;
        let tx = self.conn.transaction()?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM layout_claims WHERE path=?1)",
            [path],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(Error::Conflict);
        }
        tx.execute(
            "INSERT OR IGNORE INTO files(task,path) VALUES(?1,?2)",
            params![id.1, path],
        )?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM files WHERE task=?1 AND path=?2)",
            params![id.1, path],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Error::Conflict);
        }
        // 同一文件只接受同一套证据，HTTP 重定向、更换验证器或混合种子退化都不能拼接。
        let previous = tx
            .query_row(
                "SELECT evidence FROM checkpoints WHERE task=?1 LIMIT 1",
                [id.1],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        if let Some(value) = previous {
            let old: Evidence = decode(value)?;
            if !old.compatible(&block.evidence) {
                return Err(Error::Conflict);
            }
        }
        let start = block.range.start.to_be_bytes();
        let stop = block.range.end.to_be_bytes();
        // 已提交的区间互不重叠。只需定位起点小于新终点的最后一项，
        // 再判断它与新起点的关系，避免顺序写入时反复扫描所有旧断点。
        let overlap = tx
            .query_row(
                "SELECT stop>?2, start=?2 AND stop=?3 AND digest=?4 AND evidence=?5
                 FROM checkpoints WHERE task=?1 AND start<?3 ORDER BY start DESC LIMIT 1",
                params![id.1, start, stop, block.sha256, evidence],
                |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
            )
            .optional()?;
        match overlap {
            Some((true, false)) => return Err(Error::Conflict),
            Some((true, true)) => {}
            Some((false, _)) | None => {
                tx.execute(
                    "INSERT INTO checkpoints(task,start,stop,version,digest,evidence)
                VALUES(?1,?2,?3,1,?4,?5)",
                    params![id.1, start, stop, block.sha256, evidence],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 非托管单文件的初始进度只依赖数据库，不探测路径、不打开文件。
    pub(super) fn checkpoint_ranges(
        &self,
        state: &TaskState,
    ) -> Result<Vec<Range<u64>>, RecoveryError> {
        if self.file(state.id)?.is_none() {
            if state.completed && state.size != 0 {
                return Err(Error::InvalidStore.into());
            }
            return Ok(Vec::new());
        }
        let mut ranges = Vec::new();
        let mut end = 0;
        for block in self.checkpoints(state.id)? {
            if block.range.start < end
                || block.range.is_empty()
                || block.range.end > state.size
                || block.evidence.protocol()? != state.key.protocol
            {
                return Err(Error::InvalidStore.into());
            }
            end = block.range.end;
            ranges.push(block.range);
        }
        Ok(ranges)
    }

    /// 未托管的断点文件由调用方创建。只有明确丢失才撤销，不替调用方重建。
    pub(crate) fn prepare_checkpoints(
        &mut self,
        mut state: TaskState,
    ) -> Result<bool, RecoveryError> {
        let Some(path) = self.file(state.id)? else {
            return Ok(false);
        };
        if (super::layout::OwnedFile { path }).check_for_resume()? {
            return Ok(true);
        }
        state.completed = false;
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM files WHERE task=?1", [state.id.1])?;
        Self::write_tasks(&tx, std::slice::from_ref(&state))?;
        tx.commit()?;
        Ok(false)
    }

    pub fn verification(&self, id: TaskId, size: u64) -> Result<Verification, Error> {
        let path = self.file(id)?.ok_or(Error::NotVerified)?;
        let mut blocks = self.checkpoints(id)?;
        if blocks.is_empty() {
            blocks = self
                .units(id)?
                .into_iter()
                .map(|u| Checkpoint {
                    path: path.clone(),
                    range: u.range,
                    sha256: u.sha256,
                    evidence: u.evidence,
                })
                .collect();
        }
        Ok(Verification {
            id,
            path,
            size,
            blocks,
        })
    }

    pub fn finalize(&mut self, checked: CheckedFile, target: PathBuf) -> Result<PathBuf, Error> {
        checked.validate()?;
        let CheckedFile { id, source, .. } = checked;
        let dest = files::canonical(&target)?;
        // 改名事务已完成、任务终态尚未提交时回放相同命令。
        if source == dest {
            return Ok(dest);
        }
        if files::occupied(&dest)? {
            return Err(Error::Conflict);
        }
        self.free_path(&dest)?;
        self.conn.execute(
            "INSERT INTO pending_fs(task,destination) VALUES(?1,?2)",
            params![id.1, dest.to_str().ok_or(Error::InvalidInput)?],
        )?;
        self.finish_move(id, &source, &dest)?;
        Ok(dest)
    }

    fn finish_move(&mut self, id: TaskId, source: &Path, dest: &Path) -> Result<(), Error> {
        // 尚未创建目标时可以撤销意图。发布已开始时保留记录，重启按内容继续。
        if let Err(error) = files::publish(source, dest) {
            if files::occupied(source)? && (error == Error::Conflict || !files::occupied(dest)?) {
                self.conn
                    .execute("DELETE FROM pending_fs WHERE task=?1", [id.1])?;
                return Err(error);
            }
            return Err(Error::Storage);
        }
        self.commit_move(id, dest)
    }

    fn commit_move(&mut self, id: TaskId, dest: &Path) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE files SET path=?1 WHERE task=?2",
            params![dest.to_str().ok_or(Error::InvalidInput)?, id.1],
        )?;
        let mut task: TaskState =
            decode(tx.query_row("SELECT state FROM tasks WHERE id=?1", [id.1], |r| r.get(0))?)?;
        if let Some(manifest) = &mut task.manifest {
            manifest.relocate(dest.to_path_buf())?;
            tx.execute(
                "UPDATE tasks SET state=?1 WHERE id=?2",
                params![encode(&task)?, id.1],
            )?;
        }
        tx.execute("DELETE FROM pending_fs WHERE task=?1", [id.1])?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn prepare_move(&mut self, state: &mut TaskState) -> Result<(), Error> {
        if self.has_pending_move(state.id)? {
            self.recover_moves(Some(state.id))?;
            if let Some(manifest) = &mut state.manifest {
                manifest.relocate(self.file(state.id)?.ok_or(Error::InvalidStore)?)?;
            }
        }
        Ok(())
    }

    /// 加载时仅检查数据库约束。任务被调度后，才允许核对并完成该任务中断的发布。
    pub(super) fn recover_moves(&mut self, scheduled: Option<TaskId>) -> Result<(), Error> {
        let moves = self.conn.prepare("SELECT task,destination,state FROM pending_fs JOIN tasks ON tasks.id=pending_fs.task
            WHERE ?1 IS NULL OR task=?1")?
            .query_map([scheduled.map(|id| id.1)],|r|Ok((r.get::<_,i64>(0)?,PathBuf::from(r.get::<_,String>(1)?),r.get::<_,Vec<u8>>(2)?)))?
            .collect::<Result<Vec<_>,_>>()?;
        for (seq, dest, raw) in moves {
            let id = TaskId(self.namespace, seq);
            let state: TaskState = decode(raw)?;
            let source = self.file(id)?.ok_or(Error::InvalidStore)?;
            if state.id != id || !dest.is_absolute() || !source.is_absolute() || source == dest {
                return Err(Error::InvalidStore);
            }
            self.free_path(&dest)?;
            if scheduled.is_none() {
                continue;
            }
            if files::canonical(&dest)? != dest || files::canonical(&source)? != source {
                return Err(Error::FileChanged);
            }
            let source_present = files::occupied(&source)?;
            if source_present {
                self.verification(id, state.size)?.check()?;
            }
            if !files::occupied(&dest)? {
                if !source_present {
                    return Err(Error::FileChanged);
                }
                match self.finish_move(id, &source, &dest) {
                    Ok(()) | Err(Error::Conflict) => continue,
                    Err(error) => return Err(error),
                }
            }
            // 目标可能是已发布的结果，也可能是中断后才出现的文件。
            // 只接受完整断点覆盖且内容相符的目标，冲突时保留两端。
            let mut job = self.verification(id, state.size)?;
            job.path = dest.clone();
            match job.check() {
                Ok(_) => {}
                Err(Error::FileChanged) if source_present => {
                    self.conn
                        .execute("DELETE FROM pending_fs WHERE task=?1", [id.1])?;
                    continue;
                }
                Err(error) => return Err(error),
            }
            if source_present {
                files::finish_publish(&source, &dest)?;
            } else {
                files::sync_parent(&source)?;
            }
            self.commit_move(id, &dest)?;
        }
        Ok(())
    }
}

/// 在事务内只取得不可变清单。磁盘复核不持有控制器、SQLite 连接或事务。
pub(crate) struct Verification {
    id: TaskId,
    path: PathBuf,
    size: u64,
    blocks: Vec<Checkpoint>,
}

pub(crate) struct CheckedFile {
    id: TaskId,
    source: PathBuf,
    modified: std::time::SystemTime,
    size: u64,
}

impl CheckedFile {
    pub fn validate(&self) -> Result<(), Error> {
        let meta = files::checked_metadata(&self.source)?;
        if meta.len() != self.size
            || meta.modified().storage("modified", &self.source)? != self.modified
        {
            return Err(Error::FileChanged);
        }
        Ok(())
    }
}

impl Verification {
    pub fn check(self) -> Result<CheckedFile, Error> {
        let metadata = files::checked_metadata(&self.path)?;
        if metadata.len() != self.size {
            return Err(Error::FileChanged);
        }
        let modified = metadata.modified().storage("modified", &self.path)?;
        let mut end = 0;
        for mut block in self.blocks {
            if block.range.start != end {
                return Err(Error::NotVerified);
            }
            block.path = self.path.clone();
            block.verify(false)?;
            end = block.range.end;
        }
        if end != self.size {
            return Err(Error::NotVerified);
        }
        let checked = CheckedFile {
            id: self.id,
            source: self.path,
            modified,
            size: self.size,
        };
        checked.validate()?;
        Ok(checked)
    }
}
