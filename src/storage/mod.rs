//! SQLite 连接由 Manager 独占。每个任务及其子记录在同一事务保存。

use std::{collections::HashMap, path::Path};

use rusqlite::{Connection, Row, Transaction, params};

use crate::task::{Protocol, Status, Task, TaskExtents, TaskFile, TaskKey, TorrentLocation};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// 管理任务、文件和协议扩展的存储连接。
pub(crate) struct TaskStore(Connection);

/// 旧状态是 JSON 枚举字符串。仅在版本升级时转换一次，和 URL 更新一起提交。
fn migrate_v3(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "UPDATE tasks SET status = lower(trim(status, char(34)))",
        [],
    )?;
    let updates = {
        let mut stmt = tx.prepare("SELECT id,task_id FROM tasks WHERE protocol=?1 ORDER BY id")?;
        stmt.query_map([Protocol::Http as u8], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (id, old) in updates {
        if let Ok(url) = reqwest::Url::parse(&old)
            && url.as_str() != old
        {
            // 同一客户端可能已有规范化后的任务。保留冲突的原记录、文件和断点。
            if tx.execute(
                "UPDATE OR IGNORE tasks SET task_id=?1 WHERE id=?2",
                params![url.as_str(), id],
            )? == 0
            {
                tracing::warn!(id, "已有同地址任务，保留原任务标识");
            }
        }
    }
    Ok(())
}

// read_summary 按列号读取，详情查询在这个顺序后追加 TASK_DETAILS。
// id 是 SQLite 内部主键，子表的 task_id 指向它。主表的 task_id 才是 URL 或 infohash。
const TASK_FIELDS: &str = "id, task_id, app_id, protocol, magnet_url, name,
                    save_path, wrapper_path, status, total_size, total_done, supports_range,
                    max_download_rate, max_upload_rate, created_at, updated_at, completed_at,
                    last_error, delete_files, failure_kind, http_status";
const TASK_DETAILS: &str = "torrent_path, download_rate_history, upload_rate_history";

fn read_summary(row: &Row<'_>) -> Result<Task> {
    let protocol = match row.get::<_, u8>(3)? {
        0 => Protocol::Http,
        1 => Protocol::Torrent,
        _ => return Err("未知下载协议".into()),
    };
    let mut task = Task {
        task_id: row.get(1)?,
        client_id: row.get(2)?,
        protocol,
        magnet_url: row.get(4)?,
        torrent_path: None,
        name: row.get(5)?,
        save_path: row.get::<_, String>(6)?.into(),
        wrapper_path: crate::task::WrapperPath::from_db(row.get(7)?),
        status: Status::from_db(&row.get::<_, String>(8)?).ok_or("未知任务状态")?,
        total_size: optional_u64(row, 9)?,
        total_done: read_u64(row, 10)?,
        bt_piece_bytes: None,
        supports_range: row.get(11)?,
        download_rate_history: Vec::new(),
        upload_rate_history: Vec::new(),
        max_rate: row.get(12)?,
        max_upload_rate: row.get(13)?,
        created_at: read_u64(row, 14)?,
        modified_at: read_u64(row, 15)?,
        completed_at: read_u64(row, 16)?,
        message: row.get(17)?,
        delete_files: row.get(18)?,
        failure_kind: row.get(19)?,
        http_status: row.get(20)?,
        directory: Default::default(),
        files: Vec::new(),
        extents: TaskExtents::default(),
        rate: -1.0,
        upload_rate: None,
        http_parts: Default::default(),
    };
    task.restore_directory();
    Ok(task)
}

fn read_task(row: &Row<'_>) -> Result<Task> {
    let mut task = read_summary(row)?;
    task.torrent_path = row
        .get::<_, Option<String>>(21)?
        .as_deref()
        .map(serde_json::from_str::<TorrentLocation>)
        .transpose()?;
    task.download_rate_history = parse_json(row, 22)?;
    task.upload_rate_history = parse_json(row, 23)?;
    // 旧版前 1000 格为进度采样，最后 50 格为归档，不能直接截取前 100 格。
    for history in [
        &mut task.download_rate_history,
        &mut task.upload_rate_history,
    ] {
        if history.len() == 1050 {
            let mut points = history.split_off(1000);
            let end = history.iter().rposition(|&v| v >= 0.0).map_or(0, |i| i + 1);
            let recent = &history[end.saturating_sub(50)..end];
            points.resize(100 - recent.len(), -1.0);
            points.extend_from_slice(recent);
            *history = points;
        }
    }
    Ok(task)
}

impl TaskStore {
    /// 初次使用建表，旧库在同一事务内升级数据和版本号。失败时保留原版本供下次重试。
    pub fn open(work_dir: &Path) -> Result<Self> {
        let mut db = Connection::open(work_dir.join("tasks.sqlite3"))?;
        db.execute_batch("PRAGMA foreign_keys = ON;")?;
        let version: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        const SCHEMA_VERSION: u32 = 4;
        if version > SCHEMA_VERSION {
            tracing::error!(
                operation = "check_schema",
                version,
                supported = SCHEMA_VERSION,
                "任务库来自更新版本的引擎，停止加载"
            );
            return Err("任务数据库版本高于当前程序支持的版本".into());
        }
        if version < SCHEMA_VERSION {
            tracing::info!(
                operation = "prepare_schema",
                from_version = version,
                to_version = SCHEMA_VERSION,
                "开始建表或升级任务库"
            );
            let tx = db.transaction()?;
            if version == 1 {
                tx.execute_batch("ALTER TABLE tasks RENAME COLUMN sandbox_save_path TO save_path")?;
            }
            if version == 0 {
                tx.execute_batch(include_str!("schema.sql"))?;
            } else {
                if version < 3 {
                    migrate_v3(&tx)?;
                }
                // 旧任务没有结构化原因，保留原始错误供诊断，不猜测状态码。
                tx.execute_batch(
                    "ALTER TABLE tasks ADD COLUMN failure_kind TEXT;
                     ALTER TABLE tasks ADD COLUMN http_status INTEGER;",
                )?;
            }
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            tx.commit()?;
            tracing::info!(
                operation = "prepare_schema",
                version = SCHEMA_VERSION,
                "任务库已就绪"
            );
        }
        Ok(Self(db))
    }

    /// iOS 容器的绝对路径可能变化，按当前 Documents 重建本机下载目录。
    /// 其他平台只替换旧版占位符 document，保留用户给每个任务选择的目录。
    pub(crate) fn prepare_paths(&self, documents: &Path, ios: bool, client_id: &str) -> Result<()> {
        let path = documents.join("download");
        let sql = if ios {
            "UPDATE tasks SET save_path = ?1 WHERE app_id = ?2 AND save_path <> ?1"
        } else {
            "UPDATE tasks SET save_path = ?1 WHERE app_id = ?2 AND save_path = 'document'"
        };
        let updated = self
            .0
            .execute(sql, params![path.to_string_lossy(), client_id])?;
        if updated != 0 {
            tracing::info!(
                operation = "prepare_paths",
                ios,
                updated,
                "已更新本机任务的保存目录"
            );
        }
        Ok(())
    }

    pub fn list_completed(&self) -> Result<Vec<(Task, bool)>> {
        self.summaries("t.status=?1", &[&Status::Completed.as_db()])
    }

    pub fn find_summary(&self, key: &TaskKey) -> Result<Option<(Task, bool)>> {
        Ok(self
            .summaries(
                "t.app_id=?1 AND t.protocol=?2 AND t.task_id=?3",
                &[&key.client_id, &(key.protocol as u8), &key.task_id],
            )?
            .pop())
    }

    /// 全量与增量共用同一投影，跳过历史和区间。判断目录只需知道是否存在第二个文件。
    fn summaries(
        &self,
        predicate: &str,
        args: &[&dyn rusqlite::ToSql],
    ) -> Result<Vec<(Task, bool)>> {
        let mut stmt = self.0.prepare_cached(&format!(
            "SELECT {TASK_FIELDS},
            EXISTS(SELECT 1 FROM task_files f WHERE f.task_id=t.id LIMIT 1 OFFSET 1) AS multiple_files
            FROM tasks t WHERE {predicate}"
        ))?;
        let mut rows = stmt.query(args)?;
        let mut tasks = Vec::new();
        while let Some(row) = rows.next()? {
            tasks.push((read_summary(row)?, row.get("multiple_files")?));
        }
        Ok(tasks)
    }

    /// 启动时一次加载所有客户端的未完成任务，只有本机任务参与调度。
    pub fn load_unfinished(&self) -> Result<Vec<Task>> {
        self.load("t.status <> ?1", &[&Status::Completed.as_db()])
    }

    /// 检查操作目标或旧版 ID 是否存在，无需为此读取全部文件和区间。
    pub fn contains(&self, key: &TaskKey) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE app_id=?1 AND protocol=?2 AND task_id=?3)",
            params![key.client_id, key.protocol as u8, key.task_id],
            |row| row.get(0),
        )?)
    }

    pub fn find_task(&self, key: &TaskKey) -> Result<Option<Task>> {
        Ok(self
            .load(
                "t.app_id=?1 AND t.protocol=?2 AND t.task_id=?3",
                &[&key.client_id, &(key.protocol as u8), &key.task_id],
            )?
            .pop())
    }

    /// 条件只来自上面的固定 SQL，参数全部绑定。三次查询按主键合并，文件按原索引排序。
    fn load(&self, predicate: &str, args: &[&dyn rusqlite::ToSql]) -> Result<Vec<Task>> {
        let mut stmt = self.0.prepare(&format!(
            "SELECT {TASK_FIELDS}, {TASK_DETAILS} FROM tasks t WHERE {predicate}"
        ))?;
        let mut rows = stmt.query(args)?;
        let mut tasks = Vec::new();
        let mut positions = HashMap::new();
        while let Some(row) = rows.next()? {
            let row_id = row.get::<_, i64>(0)?;
            positions.insert(row_id, tasks.len());
            tasks.push(read_task(row).inspect_err(|_| {
                tracing::error!(
                    operation = "read_task",
                    row_id,
                    "任务记录损坏或字段格式不兼容"
                );
            })?);
        }
        if tasks.is_empty() {
            return Ok(tasks);
        }
        let mut files = self.0.prepare(&format!(
            "SELECT f.task_id,f.file_index,f.relative_path,f.size,f.selected,f.segments
            FROM tasks t JOIN task_files f ON f.task_id=t.id WHERE {predicate}
            ORDER BY f.task_id,f.file_index"
        ))?;
        let mut rows = files.query(args)?;
        while let Some(row) = rows.next()? {
            let row_id = row.get::<_, i64>(0)?;
            let pos = positions.get(&row_id).ok_or("缺少文件所属任务")?;
            let segments: Option<String> = row.get(5)?;
            let index = row.get(1)?;
            tasks[*pos].files.push(TaskFile {
                index,
                relative_path: row.get::<_, String>(2)?.into(),
                size: optional_u64(row, 3)?,
                selected: row.get(4)?,
                // 增量更新的旧记录还可能包含 JSON null。
                segments: segments
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .inspect_err(|_| {
                        tracing::error!(
                            operation = "read_segments",
                            row_id,
                            file_index = index,
                            "无法读取文件的分片记录"
                        );
                    })?
                    .flatten(),
            });
        }
        let mut extents = self.0.prepare(&format!(
            "SELECT e.task_id,e.format_version,e.http_etag,e.http_content_length,e.bt_resume_blob
            FROM tasks t JOIN task_extents e ON e.task_id=t.id WHERE {predicate}"
        ))?;
        let mut rows = extents.query(args)?;
        while let Some(row) = rows.next()? {
            let pos = positions
                .get(&row.get::<_, i64>(0)?)
                .ok_or("缺少恢复数据所属任务")?;
            let version = row.get::<_, u32>(1)?;
            if version != 1 {
                tracing::error!(operation = "read_extents", task = %crate::logging::task_tag(&tasks[*pos].task_id), version, "不支持此版本的断点数据");
                return Err("不支持的任务恢复数据版本".into());
            }
            tasks[*pos].extents = TaskExtents {
                http_etag: row.get(2)?,
                http_content_length: optional_u64(row, 3)?,
                bt_resume_blob: row.get(4)?,
            };
        }
        for task in &tasks {
            task.restore_parts();
        }
        Ok(tasks)
    }

    /// 新增或更新一个任务及其子记录。
    pub fn save(&mut self, task: &Task) -> Result<()> {
        let tx = self.0.transaction()?;
        Self::write(&tx, task)?;
        tx.commit()?;
        Ok(())
    }

    /// 进度采样不删除重建文件表。仅更新区间发生变化的文件。
    pub fn save_bt_progress(
        &mut self,
        task: &Task,
        indices: &std::collections::HashSet<u32>,
    ) -> Result<()> {
        let tx = self.0.transaction()?;
        let id: i64 = tx.query_row(
            "UPDATE tasks SET total_done=?1, updated_at=?2, download_rate_history=?3,
             upload_rate_history=?4, max_download_rate=?5, max_upload_rate=?6
             WHERE app_id=?7 AND protocol=?8 AND task_id=?9 RETURNING id",
            params![
                i64::try_from(task.total_done)?,
                i64::try_from(task.modified_at)?,
                serde_json::to_string(&task.download_rate_history)?,
                serde_json::to_string(&task.upload_rate_history)?,
                task.max_rate,
                task.max_upload_rate,
                task.client_id,
                task.protocol as u8,
                task.task_id
            ],
            |row| row.get(0),
        )?;
        if !indices.is_empty() {
            let mut update = tx.prepare_cached(
                "UPDATE task_files SET segments=?1 WHERE task_id=?2 AND file_index=?3",
            )?;
            for index in indices {
                let pos = task
                    .files
                    .binary_search_by_key(index, |f| f.index)
                    .map_err(|_| "BT 文件索引不存在")?;
                if update.execute(params![
                    task.files[pos]
                        .segments
                        .as_ref()
                        .map(serde_json::to_string)
                        .transpose()?,
                    id,
                    index
                ])? != 1
                {
                    return Err("保存 BT 区间时文件不存在".into());
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 纯状态切换不重写文件列表和断点。
    pub fn save_status(&self, task: &Task) -> Result<()> {
        let changed = self.0.execute(
            "UPDATE tasks SET status=?1, updated_at=?2, last_error=?3, delete_files=?4, failure_kind=?8, http_status=?9
             WHERE app_id=?5 AND protocol=?6 AND task_id=?7",
            params![
                task.status.as_db(),
                i64::try_from(task.modified_at)?,
                task.message,
                task.delete_files,
                task.client_id,
                task.protocol as u8,
                task.task_id, task.failure_kind, task.http_status
            ],
        )?;
        if changed != 1 {
            return Err("更新状态时任务不存在".into());
        }
        Ok(())
    }

    /// 预删除任务及级联记录。调用方在引擎清理成功后提交，提前退出时自动回滚。
    pub fn begin_delete(&mut self, task: &Task) -> Result<Transaction<'_>> {
        let tx = self.0.transaction()?;
        let changed = tx.execute(
            "DELETE FROM tasks WHERE app_id=?1 AND protocol=?2 AND task_id=?3",
            params![task.client_id, task.protocol as u8, task.task_id],
        )?;
        if changed != 1 {
            return Err("未能删除任务记录".into());
        }
        Ok(tx)
    }

    /// 写入同一份任务快照，保证资源校验字段和区间一起提交。
    fn write(tx: &Transaction<'_>, task: &Task) -> Result<()> {
        let row_id: i64 = tx.query_row(
            "INSERT INTO tasks (app_id, protocol, task_id, magnet_url, torrent_path, name,
             save_path, wrapper_path, status, total_size, total_done, supports_range,
             download_rate_history, upload_rate_history, max_download_rate, max_upload_rate,
             created_at, updated_at, completed_at, last_error, delete_files, failure_kind, http_status)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)
             ON CONFLICT(app_id, protocol, task_id) DO UPDATE SET
               magnet_url=excluded.magnet_url, torrent_path=excluded.torrent_path, name=excluded.name,
               save_path=excluded.save_path, wrapper_path=excluded.wrapper_path,
               status=excluded.status, total_size=excluded.total_size, total_done=excluded.total_done,
               supports_range=excluded.supports_range, download_rate_history=excluded.download_rate_history,
               upload_rate_history=excluded.upload_rate_history, max_download_rate=excluded.max_download_rate,
               max_upload_rate=excluded.max_upload_rate, updated_at=excluded.updated_at,
               completed_at=excluded.completed_at, last_error=excluded.last_error, delete_files=excluded.delete_files,
               failure_kind=excluded.failure_kind, http_status=excluded.http_status
             RETURNING id",
            params![task.client_id, task.protocol as u8, task.task_id, task.magnet_url,
                task.torrent_path.as_ref().map(serde_json::to_string).transpose()?, task.name,
                task.save_path.to_string_lossy(), task.wrapper_path.as_db().map(Path::to_string_lossy),
                task.status.as_db(), task.total_size.map(i64::try_from).transpose()?, i64::try_from(task.total_done)?, task.supports_range,
                serde_json::to_string(&task.download_rate_history)?, serde_json::to_string(&task.upload_rate_history)?,
                task.max_rate, task.max_upload_rate, i64::try_from(task.created_at)?, i64::try_from(task.modified_at)?, i64::try_from(task.completed_at)?,
                task.message, task.delete_files, task.failure_kind, task.http_status],
            |row| row.get(0),
        )?;
        tx.execute("DELETE FROM task_files WHERE task_id=?1", [row_id])?;
        let mut insert = tx.prepare_cached(
            "INSERT INTO task_files (task_id,file_index,relative_path,size,selected,segments)
             VALUES (?1,?2,?3,?4,?5,?6)",
        )?;
        // HTTP 当前只有一个文件。BT 文件列表按原始索引整体保存。
        for file in &task.files {
            let segments = file
                .segments
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            insert.execute(params![
                row_id,
                file.index,
                file.relative_path.to_string_lossy(),
                file.size.map(i64::try_from).transpose()?,
                file.selected,
                segments
            ])?;
        }
        let ext = &task.extents;
        if ext.http_etag.is_some() || ext.bt_resume_blob.is_some() {
            tx.execute(
                "INSERT INTO task_extents (task_id,format_version,http_etag,
                 http_content_length,bt_resume_blob,updated_at) VALUES (?1,1,?2,?3,?4,?5)
                 ON CONFLICT(task_id) DO UPDATE SET format_version=excluded.format_version,
                 http_etag=excluded.http_etag,
                 http_content_length=excluded.http_content_length,bt_resume_blob=excluded.bt_resume_blob,
                 updated_at=excluded.updated_at",
                params![row_id, ext.http_etag, ext.http_content_length.map(i64::try_from).transpose()?,
                    ext.bt_resume_blob, i64::try_from(task.modified_at)?],
            )?;
        } else {
            tx.execute("DELETE FROM task_extents WHERE task_id=?1", [row_id])?;
        }
        Ok(())
    }
}

/// SQLite 的 INTEGER 是有符号整数，拒绝损坏记录中的负数。
fn read_u64(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

/// 未知大小保存为 NULL，已知大小使用同样的整数校验。
fn optional_u64(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| {
            u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}

/// 读取以 JSON 保存的速率数组。
fn parse_json<T: serde::de::DeserializeOwned>(row: &Row<'_>, index: usize) -> Result<T> {
    Ok(serde_json::from_str(&row.get::<_, String>(index)?)?)
}

#[cfg(test)]
mod tests;
