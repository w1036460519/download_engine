//! 交换数据不随任务删除。外层来源与任务一同提交，清除任务时由外键级联删除。
use super::database::{Database, PendingInput};
use crate::{
    Error, TaskId,
    bt::{
        InfoHash, Torrent,
        catalog::{Exchange, Import, valid_digest},
    },
    controller::{Command, OperationId},
};
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::Arc;

fn store(conn: &Connection, data: &Exchange) -> Result<i64, Error> {
    let torrent = checked_torrent(data)?;
    let fingerprint = torrent.fingerprint();
    if let Some((id, old)) = conn
        .query_row(
            "SELECT id,fingerprint FROM task_metadata WHERE info_hash=?1",
            [data.identity.as_bytes()],
            |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        return if old == fingerprint {
            Ok(id)
        } else {
            Err(Error::Conflict)
        };
    }
    conn.execute(
        "INSERT INTO task_metadata(info_hash,exchange,fingerprint) VALUES(?1,?2,?3)",
        params![data.identity.as_bytes(), data.bytes.as_ref(), fingerprint],
    )?;
    Ok(conn.last_insert_rowid())
}

fn checked_torrent(data: &Exchange) -> Result<Torrent, Error> {
    let torrent =
        Torrent::decode_stored(&data.bytes, data.identity).map_err(|_| Error::InvalidStore)?;
    if !torrent.trackers().is_empty() {
        return Err(Error::InvalidStore);
    }
    Ok(torrent)
}

impl Database {
    /// 从任务关联的最小种子恢复片层。外层 Tracker 和宿主的授权数据不参与校验。
    pub(super) fn bt_torrent(conn: &Connection, id: TaskId) -> Result<Option<Torrent>, Error> {
        let data = conn
            .query_row(
                "SELECT m.info_hash,m.exchange FROM tasks t
             JOIN task_metadata m ON m.id=t.metadata_id WHERE t.id=?1",
                [id.1],
                |row| {
                    Ok(Exchange {
                        identity: InfoHash::stored(row.get(0)?)?,
                        bytes: row.get::<_, Vec<u8>>(1)?.into(),
                    })
                },
            )
            .optional()?;
        data.as_ref().map(checked_torrent).transpose()
    }

    pub(crate) fn cached_metadata(&self, hash: InfoHash) -> Result<Option<Arc<[u8]>>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT exchange FROM task_metadata WHERE info_hash=?1",
                [hash.as_bytes()],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .optional()?
            .map(Arc::from))
    }
    #[cfg(test)]
    pub(crate) fn remember_metadata(&mut self, bytes: Arc<[u8]>) -> Result<(), Error> {
        let identity = Torrent::parse(&bytes)
            .map_err(|_| Error::InvalidInput)?
            .identity();
        self.remember_selected(bytes, identity)
    }
    pub(crate) fn remember_selected(
        &mut self,
        bytes: Arc<[u8]>,
        identity: InfoHash,
    ) -> Result<(), Error> {
        let meta = Torrent::selected(&bytes, identity).map_err(|_| Error::InvalidInput)?;
        if meta.is_private() {
            return Err(Error::Blocked);
        }
        let input = meta.into_import()?;
        store(&self.conn, &input.exchange)?;
        Ok(())
    }

    /// 命令由控制器在内存排队。仅保留创建任务所需的数据，确认成功后再与任务一并落库。
    pub(crate) fn accept(
        &mut self,
        command: &Command,
        import: Option<Import>,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<OperationId, Error> {
        if let Some(source) = &input
            && (!matches!(
                command,
                Command::AddLayout { .. } | Command::PrepareMagnet { .. }
            ) || !(1..=crate::controller::TaskInput::MAX_BYTES).contains(&source.data.len())
                || (source.policy.is_some()
                    && matches!(command, Command::AddLayout {key,..} if key.protocol == crate::Protocol::Http)))
        {
            return Err(Error::InvalidInput);
        }
        if let Some(meta) = import.as_ref().and_then(|m| m.preview.as_ref()) {
            if !matches!(command, Command::AddLayout { .. }) || !valid_digest(&meta.request) {
                return Err(Error::InvalidInput);
            }
            if self.find_import(&meta.request)?.is_some()
                || self.pending.values().any(|p| {
                    p.import
                        .as_ref()
                        .and_then(|other| other.preview.as_ref())
                        .is_some_and(|other| other.request == meta.request)
                })
            {
                return Err(Error::Conflict);
            }
        }
        let info_hash = input.as_ref().and_then(|i| i.info_hash);
        if let Some(hash) = info_hash
            && (import.as_ref().is_some_and(|i| i.exchange.identity != hash)
                || self.find_bt_hash(hash)?.is_some()
                || self.pending.values().any(|p| p.info_hash == Some(hash)))
        {
            return Err(Error::Conflict);
        }
        let id = self.allocate_id()?;
        if import.is_some() || input.is_some() {
            self.pending.insert(
                id.1,
                PendingInput {
                    info_hash,
                    import,
                    input: input.map(|source| source.data),
                },
            );
        }
        Ok(id)
    }

    /// 仅读取已提交实例，不会把受理中或添加失败的来源交给驱动。
    pub(crate) fn task_inputs(&self, id: Option<TaskId>) -> Result<Vec<(TaskId, Vec<u8>)>, Error> {
        if id.is_some_and(|task| task.0 != self.namespace) {
            return Err(Error::Missing);
        }
        let query = if id.is_some() {
            "SELECT id,input FROM tasks WHERE id=?1 AND input IS NOT NULL"
        } else {
            "SELECT id,input FROM tasks WHERE input IS NOT NULL ORDER BY id"
        };
        let mut stmt = self.conn.prepare_cached(query)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(id.map(|id| id.1)), |row| {
            Ok((TaskId(self.namespace, row.get(0)?), row.get(1)?))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// 只在首次建档事务中调用。重复添加不能覆盖已有来源和 Tracker。
    pub(super) fn finish_import(
        conn: &Connection,
        task: TaskId,
        pending: &PendingInput,
    ) -> Result<(), Error> {
        if let Some(hash) = pending.info_hash {
            conn.execute(
                "UPDATE tasks SET info_hash=?2 WHERE id=?1",
                params![task.1, hash.as_bytes()],
            )?;
        }
        if let Some(meta) = &pending.import {
            let metadata = store(conn, &meta.exchange)?;
            if let Some(preview) = &meta.preview {
                conn.execute(
                    "UPDATE tasks SET input=?2,request=?3,metadata_id=?4,trackers=?5 WHERE id=?1",
                    params![
                        task.1,
                        pending.input,
                        preview.request,
                        metadata,
                        preview.trackers
                    ],
                )?;
            } else {
                // 磁链绑定沿用原任务号和输入，不覆盖任务已有的授权信息。
                conn.execute(
                    "UPDATE tasks SET metadata_id=?2,input=coalesce(input,?3) WHERE id=?1",
                    params![task.1, metadata, pending.input],
                )?;
            }
        } else {
            conn.execute(
                "UPDATE tasks SET input=?2 WHERE id=?1",
                params![task.1, pending.input],
            )?;
        }
        Ok(())
    }

    pub(crate) fn find_bt_hash(&self, hash: InfoHash) -> Result<Option<TaskId>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT id FROM tasks WHERE info_hash=?1",
                [hash.as_bytes()],
                |r| Ok(TaskId(self.namespace, r.get(0)?)),
            )
            .optional()?)
    }

    pub(crate) fn find_import(&self, request: &str) -> Result<Option<TaskId>, Error> {
        Ok(self
            .conn
            .query_row("SELECT id FROM tasks WHERE request=?1", [request], |row| {
                Ok(TaskId(self.namespace, row.get(0)?))
            })
            .optional()?)
    }

    pub(crate) fn restore_import(
        &self,
        id: TaskId,
        request: &str,
    ) -> Result<(Exchange, Vec<u8>), Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        self.conn
            .query_row(
                "SELECT m.info_hash,m.exchange,i.trackers FROM tasks i
            JOIN task_metadata m ON m.id=i.metadata_id WHERE i.id=?1 AND i.request=?2",
                params![id.1, request],
                |row| {
                    Ok((
                        Exchange {
                            identity: InfoHash::stored(row.get(0)?)?,
                            bytes: row.get::<_, Vec<u8>>(1)?.into(),
                        },
                        row.get(2)?,
                    ))
                },
            )
            .optional()?
            .ok_or(Error::Missing)
    }
}

#[cfg(test)]
mod tests;
