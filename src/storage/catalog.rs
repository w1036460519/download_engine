//! 交换数据不随任务删除。外层来源与任务一同提交，清除任务时由外键级联删除。
use super::database::{Database, encode};
use crate::{
    Error, TaskId,
    bt::{
        Torrent,
        catalog::{Exchange, Hashes, Import, valid_digest},
    },
    controller::{Command, OperationId, Outcome},
};
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::Arc;

fn store(conn: &Connection, data: &Exchange) -> Result<i64, Error> {
    let Hashes { v1, v2 } = data.hashes;
    // 任一别名命中时必须整组一致，禁止把两个不同的内容合并或替换第一份数据。
    if let Some((id, matches)) = conn
        .query_row(
            "SELECT id, v1 IS ?1 AND v2 IS ?2 FROM bt_metadata WHERE v1=?1 OR v2=?2",
            params![v1, v2],
            |row| Ok((row.get(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?
    {
        return if matches {
            Ok(id)
        } else {
            Err(Error::Conflict)
        };
    }
    conn.execute(
        "INSERT INTO bt_metadata(v1,v2,exchange) VALUES(?1,?2,?3)",
        params![v1, v2, data.bytes.as_ref()],
    )?;
    Ok(conn.last_insert_rowid())
}

impl Database {
    pub(crate) fn cached_metadata(&self, hashes: Hashes) -> Result<Option<Arc<[u8]>>, Error> {
        let (v1, v2) = (hashes.v1, hashes.v2);
        // 双身份只命中一侧或指向两个不同记录时，不能降级为普通未命中后再访问公开网络。
        let found = self
            .conn
            .query_row(
                "SELECT (?1 IS NULL OR v1 IS ?1) AND (?2 IS NULL OR v2 IS ?2), exchange
               FROM bt_metadata WHERE committed=1 AND (v1=?1 OR v2=?2)",
                params![v1, v2],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?;
        match found {
            None => Ok(None),
            Some((true, bytes)) => Ok(Some(bytes.into())),
            Some((false, _)) => Err(Error::Conflict),
        }
    }

    pub(crate) fn remember_metadata(&mut self, bytes: Arc<[u8]>) -> Result<(), Error> {
        let meta = Torrent::preview(&bytes).map_err(|_| Error::InvalidInput)?;
        if meta.is_private() {
            return Err(Error::Blocked);
        }
        let input = meta.into_import()?;
        let tx = self.conn.transaction()?;
        let id = store(&tx, &input.exchange)?;
        tx.execute(
            "UPDATE bt_metadata SET committed=1 WHERE id=?1 AND committed=0",
            [id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// 受理记录、可恢复的添加参数与导入元数据必须一同存在或一同回滚。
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
            ) || !(1..=4 * 1024 * 1024).contains(&source.data.len())
                || (source.policy.is_some()
                    && matches!(command, Command::AddLayout {key,..} if key.protocol == crate::Protocol::Http)))
        {
            return Err(Error::InvalidInput);
        }
        if let Some(meta) = &import {
            if !matches!(command, Command::AddLayout { .. }) || !valid_digest(&meta.request) {
                return Err(Error::InvalidInput);
            }
            if self.find_import(&meta.request)?.is_some() {
                return Err(Error::Conflict);
            }
        }
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO operations(command) VALUES(?1)",
            [encode(command)?],
        )?;
        let id = tx.last_insert_rowid();
        if let Some(source) = input {
            tx.execute(
                "INSERT INTO task_inputs(operation,input,initial_policy) VALUES(?1,?2,?3)",
                params![
                    id,
                    source.data,
                    source.policy.as_ref().map(encode).transpose()?
                ],
            )?;
        }
        if let Some(meta) = import {
            let metadata = store(&tx, &meta.exchange)?;
            tx.execute(
                "INSERT INTO staged_bt_inputs(operation,request,metadata,trackers) VALUES(?1,?2,?3,?4)",
                params![id, meta.request, metadata, meta.trackers],
            )?;
        }
        tx.commit()?;
        Ok(OperationId(self.namespace, id))
    }

    /// 仅读取已提交实例，不会把受理中或添加失败的来源交给驱动。
    pub(crate) fn task_inputs(&self, id: Option<TaskId>) -> Result<Vec<(TaskId, Vec<u8>)>, Error> {
        if id.is_some_and(|task| task.0 != self.namespace) {
            return Err(Error::Missing);
        }
        let query = if id.is_some() {
            "SELECT task,input FROM task_inputs WHERE task=?1"
        } else {
            "SELECT task,input FROM task_inputs WHERE task IS NOT NULL ORDER BY task"
        };
        let mut stmt = self.conn.prepare_cached(query)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(id.map(|id| id.1)), |row| {
            Ok((TaskId(self.namespace, row.get(0)?), row.get(1)?))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub(super) fn finish_import(
        conn: &Connection,
        op: OperationId,
        result: Result<Outcome, Error>,
    ) -> Result<(), Error> {
        let Some(metadata) = conn
            .query_row(
                "SELECT metadata FROM staged_bt_inputs WHERE operation=?1",
                [op.1],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
        else {
            return Ok(());
        };
        let added = matches!(result, Ok(Outcome::Added(id)) if id.1 == op.1);
        if added {
            conn.execute(
                "UPDATE bt_metadata SET committed=1 WHERE id=?1 AND committed=0",
                [metadata],
            )?;
            conn.execute("INSERT INTO bt_inputs(task,request,metadata,trackers)
                SELECT operation,request,metadata,trackers FROM staged_bt_inputs WHERE operation=?1", [op.1])?;
        }
        conn.execute("DELETE FROM staged_bt_inputs WHERE operation=?1", [op.1])?;
        if !added {
            conn.execute(
                "DELETE FROM bt_metadata WHERE id=?1 AND committed=0 AND NOT EXISTS
                (SELECT 1 FROM staged_bt_inputs WHERE metadata=?1)",
                [metadata],
            )?;
        }
        Ok(())
    }

    pub(crate) fn find_import(&self, request: &str) -> Result<Option<TaskId>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT task FROM bt_inputs WHERE request=?1",
                [request],
                |row| Ok(TaskId(self.namespace, row.get(0)?)),
            )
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
        self.conn.query_row("SELECT m.v1,m.v2,m.exchange,i.trackers FROM bt_inputs i
            JOIN bt_metadata m ON m.id=i.metadata WHERE i.task=?1 AND i.request=?2 AND m.committed=1",
            params![id.1, request], |row| Ok((Exchange {
                hashes: Hashes { v1: row.get(0)?, v2: row.get(1)? },
                bytes: row.get::<_, Vec<u8>>(2)?.into(),
            },row.get(3)?))).optional()?.ok_or(Error::Missing)
    }
}

#[cfg(test)]
mod tests;
