//! 文件清单只关联实例号。区间只要缺少本机内容摘要或协议证据，就不能在重启后复用。
use super::{
    Checkpoint, Database, Evidence, RecoveryError, StorageResult, Synced, TaskState,
    database::{decode, encode},
    files::{self, Identity},
};
use crate::{Error, TaskId};
use rusqlite::{OptionalExtension, params};
use std::{
    ops::Range,
    path::{Path, PathBuf},
};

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

    pub(super) fn file(&self, id: TaskId) -> Result<Option<(PathBuf, Identity)>, Error> {
        if self.namespace != id.0 {
            return Err(Error::Missing);
        }
        let pair = self
            .conn
            .query_row(
                "SELECT path,identity FROM files WHERE task=?1",
                [id.1],
                |r| Ok((r.get::<_, String>(0)?, r.get(1)?)),
            )
            .optional()?;
        pair.map(|(path, raw)| Ok((PathBuf::from(path), decode(raw)?)))
            .transpose()
    }

    pub fn checkpoints(&self, id: TaskId) -> Result<Vec<Checkpoint>, Error> {
        let Some((path, _)) = self.file(id)? else {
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
        let Synced { block, identity } = synced;
        if self.namespace != id.0 {
            return Err(Error::Missing);
        }
        if !identity.matches(&block.path)? {
            return Err(Error::FileChanged);
        }
        let path = block.path.to_str().ok_or(Error::InvalidInput)?;
        let raw = encode(&identity)?;
        let evidence = encode(&block.evidence)?;
        let tx = self.conn.transaction()?;
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM layout_claims WHERE path=?1 OR identity=?2)",
            params![path, raw],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(Error::Conflict);
        }
        tx.execute(
            "INSERT OR IGNORE INTO files(task,path,identity) VALUES(?1,?2,?3)",
            params![id.1, path, raw],
        )?;
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM files WHERE task=?1 AND path=?2 AND identity=?3)",
            params![id.1, path, raw],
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

    pub(super) fn revalidate(
        &mut self,
        state: &mut TaskState,
    ) -> Result<Vec<Range<u64>>, RecoveryError> {
        let mut ranges = Vec::new();
        let Some((path, identity)) = self.file(state.id)? else {
            if state.completed && state.size != 0 {
                return Err(Error::InvalidStore.into());
            }
            return Ok(ranges);
        };
        let mut invalid = Vec::new();
        let mut end = 0;
        let mut total = 0;
        // 文件被外部追加数据时，局部摘要仍可能全部正确，但不能继续宣告已完成。
        let oversized = files::metadata(&path)
            .map_err(RecoveryError::output)?
            .is_some_and(|m| m.len() > state.size);
        for block in self.checkpoints(state.id)? {
            if block.range.start < end
                || block.range.is_empty()
                || block.range.end > state.size
                || block.evidence.protocol()? != state.key.protocol
            {
                return Err(Error::InvalidStore.into());
            }
            end = block.range.end;
            if oversized {
                invalid.push(block.range.start);
                continue;
            }
            match block.verify(&identity, false) {
                Ok(()) => {
                    total += block.range.end - block.range.start;
                    ranges.push(block.range);
                }
                Err(Error::FileChanged) => invalid.push(block.range.start),
                Err(error) => return Err(RecoveryError::output(error)),
            }
        }
        if !invalid.is_empty() || (state.completed && total != state.size) {
            state.completed = false;
            let tx = self.conn.transaction()?;
            if ranges.is_empty() {
                tx.execute("DELETE FROM files WHERE task=?1", [state.id.1])?;
            } else {
                for start in invalid {
                    tx.execute(
                        "DELETE FROM checkpoints WHERE task=?1 AND start=?2",
                        params![state.id.1, start.to_be_bytes()],
                    )?;
                }
            }
            tx.execute(
                "UPDATE tasks SET state=?1 WHERE id=?2",
                params![encode(state)?, state.id.1],
            )?;
            tx.commit()?;
        }
        if !ranges.is_empty() {
            identity
                .checked_metadata(&path)
                .map_err(RecoveryError::output)?;
        }
        Ok(ranges)
    }

    pub fn verification(&self, id: TaskId, size: u64) -> Result<Verification, Error> {
        let (path, identity) = self.file(id)?.ok_or(Error::NotVerified)?;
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
            identity,
            size,
            blocks,
        })
    }

    pub fn finalize(&mut self, checked: CheckedFile, target: PathBuf) -> Result<PathBuf, Error> {
        checked.validate()?;
        let CheckedFile {
            id,
            source,
            identity,
            ..
        } = checked;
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
        self.finish_move(id, &source, &dest, &identity)?;
        Ok(dest)
    }

    fn finish_move(
        &mut self,
        id: TaskId,
        source: &Path,
        dest: &Path,
        identity: &Identity,
    ) -> Result<(), Error> {
        // 发布前的目标冲突可安全结束。发布后若落库失败，保留意图让启动恢复继续核对。
        match files::publish(source, dest, identity) {
            Ok(()) => {}
            Err(Error::Conflict) if identity.matches(source)? => {
                self.conn
                    .execute("DELETE FROM pending_fs WHERE task=?1", [id.1])?;
                return Err(Error::Conflict);
            }
            Err(error)
                if identity.matches(source)? && !dest.try_exists().storage("metadata", dest)? =>
            {
                self.conn
                    .execute("DELETE FROM pending_fs WHERE task=?1", [id.1])?;
                return Err(error);
            }
            Err(_) => return Err(Error::Storage),
        }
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

    pub(super) fn recover_moves(&mut self) -> Result<(), Error> {
        let moves = self.conn.prepare("SELECT task,destination,state FROM pending_fs JOIN tasks ON tasks.id=pending_fs.task")?
            .query_map([],|r|Ok((r.get::<_,i64>(0)?,PathBuf::from(r.get::<_,String>(1)?),r.get::<_,Vec<u8>>(2)?)))?
            .collect::<Result<Vec<_>,_>>()?;
        for (seq, dest, raw) in moves {
            let id = TaskId(self.namespace, seq);
            let state: TaskState = decode(raw)?;
            let (source, identity) = self.file(id)?.ok_or(Error::InvalidStore)?;
            if state.id != id || !dest.is_absolute() || !source.is_absolute() {
                return Err(Error::InvalidStore);
            }
            let current = if identity.matches(&source)? {
                &source
            } else {
                &dest
            };
            let mut job = self.verification(id, state.size)?;
            job.path = current.clone();
            job.check()?;
            match self.finish_move(id, &source, &dest, &identity) {
                Ok(()) | Err(Error::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// 在事务内只取得不可变清单。磁盘复核不持有控制器、SQLite 连接或事务。
pub(crate) struct Verification {
    id: TaskId,
    path: PathBuf,
    identity: Identity,
    size: u64,
    blocks: Vec<Checkpoint>,
}

pub(crate) struct CheckedFile {
    id: TaskId,
    source: PathBuf,
    identity: Identity,
    modified: std::time::SystemTime,
    size: u64,
}

impl CheckedFile {
    pub fn validate(&self) -> Result<(), Error> {
        if !self.identity.matches(&self.source)? {
            return Err(Error::FileChanged);
        }
        let meta = std::fs::metadata(&self.source).storage("metadata", &self.source)?;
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
        if !self.identity.matches(&self.path)? {
            return Err(Error::FileChanged);
        }
        let modified = std::fs::metadata(&self.path)
            .and_then(|meta| meta.modified())
            .storage("modified", &self.path)?;
        let mut end = 0;
        for mut block in self.blocks {
            if block.range.start != end {
                return Err(Error::NotVerified);
            }
            block.path = self.path.clone();
            block.verify(&self.identity, false)?;
            end = block.range.end;
        }
        if end != self.size {
            return Err(Error::NotVerified);
        }
        let checked = CheckedFile {
            id: self.id,
            source: self.path,
            identity: self.identity,
            modified,
            size: self.size,
        };
        checked.validate()?;
        Ok(checked)
    }
}
