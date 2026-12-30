//! v7/v8 仅恢复表名称不同。校验、复制、旧表清理在同一个独占事务内完成。
use super::{Database, VERSION, decode, encode};
use crate::{
    Error, TaskId,
    bt::{InfoHash, Magnet, Torrent},
    storage::{TaskState, progress},
};
use rusqlite::{Transaction, params};
use std::collections::HashSet;

pub(super) fn upgrade(tx: &Transaction<'_>, version: i32) -> Result<(), Error> {
    let resume = if version == 7 {
        "tracker_resume"
    } else {
        "task_resume"
    };
    let recognized: bool = tx.query_row(
        "SELECT
           (SELECT count(*) = 17 AND sum(strict = 1 AND name IN (
               'kernel','tasks','operations','task_inputs','files','checkpoints',
               'pending_fs','units','layout_claims','staged_layouts','ed2k_sets','body_limits',
               ?1,'bt_metadata','staged_bt_inputs','bt_inputs','bt_directories'
           )) = 17 FROM pragma_table_list
            WHERE schema='main' AND type='table' AND name NOT GLOB 'sqlite_*') AND
           (SELECT count(*) = 2 FROM pragma_table_xinfo(?1)) AND
           EXISTS(SELECT 1 FROM pragma_table_xinfo(?1)
                  WHERE name='task' AND type='INTEGER' AND pk=1) AND
           EXISTS(SELECT 1 FROM pragma_table_xinfo(?1)
                  WHERE name='snapshot' AND type='BLOB' AND [notnull]=1) AND
           EXISTS(SELECT 1 FROM pragma_foreign_key_list(?1)
                  WHERE [table]='tasks' AND [from]='task' AND [to]='id' AND on_delete='CASCADE')",
        [resume],
        |r| r.get(0),
    )?;
    if !recognized {
        return Err(Error::InvalidStore);
    }
    tx.execute_batch(&format!(
        "ALTER TABLE {resume} RENAME TO old_resume;
                              ALTER TABLE tasks RENAME TO old_tasks;"
    ))?;
    tx.execute_batch(include_str!("../schema.sql"))?;
    let (namespace, settings, last_id): (i64, Vec<u8>, i64) = tx.query_row(
        "SELECT namespace,settings,max(
            coalesce((SELECT seq FROM sqlite_sequence WHERE name='operations'),0),
            coalesce((SELECT max(id) FROM old_tasks),0),
            coalesce((SELECT max(revision) FROM body_limits),0))
         FROM kernel WHERE singleton=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    tx.execute(
        "INSERT INTO config(key,value,revision) VALUES ('kernel/namespace',?1,?2),('kernel/settings',?3,NULL)",
        params![encode(&namespace)?,last_id,settings],
    )?;
    copy_metadata(tx)?;
    tx.execute_batch(
        "INSERT INTO tasks(id,state,input,request,metadata_id,trackers,root,paths)
         SELECT t.id,t.state,i.input,b.request,b.metadata,b.trackers,d.root,d.paths
         FROM old_tasks t
         LEFT JOIN task_inputs i ON i.task=t.id
         LEFT JOIN bt_inputs b ON b.task=t.id
         LEFT JOIN bt_directories d ON d.task=t.id;
         INSERT INTO task_metadata(task,hashes) SELECT task,hashes FROM ed2k_sets;
         INSERT INTO task_resume(task,snapshot) SELECT task,snapshot FROM old_resume;
         INSERT INTO config(key,value,task,revision)
         SELECT 'kernel/limit/'||CAST(scope AS TEXT),setting,task,revision FROM body_limits;",
    )?;
    copy_files(tx, namespace)?;
    progress::migrate(tx)?;
    // 不重放旧命令，也不根据未提交的来源、改选或发布记录操作物理文件。
    tx.execute_batch(
        "DROP TABLE old_resume; DROP TABLE task_inputs; DROP TABLE pending_fs;
         DROP TABLE checkpoints; DROP TABLE files; DROP TABLE units; DROP TABLE layout_claims;
         DROP TABLE staged_layouts; DROP TABLE ed2k_sets; DROP TABLE body_limits;
         DROP TABLE staged_bt_inputs; DROP TABLE bt_inputs; DROP TABLE bt_metadata;
         DROP TABLE bt_directories; DROP TABLE operations; DROP TABLE old_tasks; DROP TABLE kernel;",
    )?;
    tx.pragma_update(None, "user_version", VERSION)?;
    Ok(())
}

/// 逐条验证旧缓存，避免一次把所有大种子读入内存。未完成的导入不产生共享元数据。
fn copy_metadata(tx: &Transaction<'_>) -> Result<(), Error> {
    let mut stmt = tx.prepare("SELECT id,v1,v2,exchange FROM bt_metadata WHERE committed=1")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let identity = legacy_identity(row.get(1)?, row.get(2)?)?;
        let bytes: Vec<u8> = row.get(3)?;
        let torrent = Torrent::parse(&bytes).map_err(|_| Error::InvalidStore)?;
        if torrent.identity() != identity || !torrent.trackers().is_empty() {
            return Err(Error::InvalidStore);
        }
        tx.execute(
            "INSERT INTO task_metadata(id,info_hash,exchange,fingerprint) VALUES(?1,?2,?3,?4)",
            params![id, identity.as_bytes(), bytes, torrent.fingerprint()],
        )?;
    }
    // 保留旧主键后再为仅含 btmh 的来源补入独立的缓存记录。
    tx.execute_batch(
        "INSERT INTO task_metadata(fingerprint,info_hash,exchange)
        SELECT 'bt2:'||substr(m.fingerprint,5),b.v2,b.exchange
        FROM bt_metadata b JOIN task_metadata m ON m.id=b.id
        WHERE b.committed=1 AND b.v1 IS NOT NULL AND b.v2 IS NOT NULL;",
    )?;
    Ok(())
}

/// 清单仅在与旧归属表逐一吻合时迁移，禁止凭单侧路径重新发放删除权限。
fn copy_files(tx: &Transaction<'_>, namespace: i64) -> Result<(), Error> {
    let mut stmt = tx.prepare("SELECT id,state FROM old_tasks")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let mut task: TaskState = decode(row.get(1)?)?;
        if task.id != TaskId(namespace, id) {
            return Err(Error::InvalidStore);
        }
        if task.purging {
            task.purging = false;
            task.paused = true;
            task.completed = false;
            tx.execute(
                "UPDATE tasks SET state=?2 WHERE id=?1",
                params![id, encode(&task)?],
            )?;
        }
        if let Some(manifest) = &task.manifest {
            manifest.validate(task.key.protocol)?;
            let mut claims = tx.prepare_cached(
                "SELECT path FROM files WHERE task=?1 UNION ALL SELECT path FROM layout_claims WHERE task=?1")?
                .query_map([id],|r|r.get::<_,String>(0))?
                .collect::<Result<HashSet<_>,_>>()?;
            for file in manifest.claims() {
                if !claims.remove(file.path.to_str().ok_or(Error::InvalidStore)?) {
                    return Err(Error::InvalidStore);
                }
            }
            if !claims.is_empty() {
                return Err(Error::InvalidStore);
            }
            Database::ensure_layout(tx, &task)?;
        } else {
            // 旧非托管文件只保留原有路径，不再恢复其独立断点。
            tx.execute(
                "INSERT INTO task_files(task,file_index,path,offset,size,selected)
                        SELECT task,0,path,zeroblob(8),?2,1 FROM files WHERE task=?1",
                params![id, task.size.to_be_bytes()],
            )?;
        }
    }
    Ok(())
}

fn legacy_identity(short: Option<[u8; 20]>, full: Option<[u8; 32]>) -> Result<InfoHash, Error> {
    short
        .map(InfoHash::Sha1)
        .or_else(|| full.map(InfoHash::Sha256))
        .ok_or(Error::InvalidStore)
}

// 保留任务号和外键。表替换和补全身份共用开库的独占事务。
pub(super) fn single_hash(tx: &Transaction<'_>) -> Result<(), Error> {
    let recognized:bool=tx.query_row("SELECT count(*)=7 FROM pragma_table_info('task_metadata') WHERE name IN ('task','id','v1','v2','exchange','hashes','fingerprint')",[],|r|r.get(0))?;
    if !recognized {
        return Err(Error::InvalidStore);
    }
    tx.execute_batch("ALTER TABLE tasks ADD COLUMN info_hash BLOB CHECK(info_hash IS NULL OR length(info_hash) IN (20,32));
    CREATE UNIQUE INDEX tasks_identity ON tasks(info_hash);
    CREATE TEMP TABLE old_links AS SELECT id,request,metadata_id,trackers FROM tasks WHERE metadata_id IS NOT NULL;
    UPDATE tasks SET request=NULL,metadata_id=NULL,trackers=NULL WHERE metadata_id IS NOT NULL;
    CREATE TEMP TABLE old_exchange AS SELECT * FROM task_metadata;
    DROP TABLE task_metadata;")?;
    let schema = include_str!("../schema.sql");
    let start = schema
        .find("CREATE TABLE task_metadata (")
        .ok_or(Error::InvalidStore)?;
    let ddl = schema[start..]
        .split_once(';')
        .ok_or(Error::InvalidStore)?
        .0;
    tx.execute_batch(ddl)?;
    tx.execute_batch("INSERT INTO task_metadata(id,task,fingerprint,info_hash,exchange,hashes)
    SELECT id,task,replace(fingerprint,'bt-hybrid:','bt1:'),coalesce(v1,v2),exchange,hashes FROM old_exchange;
    INSERT INTO task_metadata(fingerprint,info_hash,exchange)
    SELECT replace(fingerprint,'bt-hybrid:','bt2:'),v2,exchange FROM old_exchange WHERE v1 IS NOT NULL AND v2 IS NOT NULL;
    UPDATE tasks SET (request,metadata_id,trackers)=(SELECT request,metadata_id,trackers FROM old_links WHERE old_links.id=tasks.id) WHERE id IN(SELECT id FROM old_links);
    DROP TABLE old_links; DROP TABLE old_exchange;")?;
    identities(tx)?;
    tx.pragma_update(None, "user_version", VERSION)?;
    Ok(())
}

pub(super) fn identities(tx: &Transaction<'_>) -> Result<(), Error> {
    let mut stmt=tx.prepare("SELECT t.id,t.input,m.info_hash,m.fingerprint FROM tasks t LEFT JOIN task_metadata m ON t.metadata_id=m.id WHERE t.input IS NOT NULL OR m.info_hash IS NOT NULL")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let input: Option<Vec<u8>> = row.get(1)?;
        let selected = input
            .as_deref()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).ok())
            .and_then(|v| {
                let source = v.get("source")?;
                if source.get("kind")?.as_str()? != "public_magnet" {
                    return None;
                }
                Magnet::parse(source.get("uri")?.as_str()?)
                    .ok()
                    .map(|m| m.identity())
            });
        let stored = row
            .get::<_, Option<Vec<u8>>>(2)?
            .map(InfoHash::stored)
            .transpose()?;
        let Some(hash) = selected.or(stored) else {
            continue;
        };
        if input.is_some() {
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE info_hash=?1)",
                [hash.as_bytes()],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(Error::Conflict);
            }
            tx.execute(
                "UPDATE tasks SET info_hash=?2 WHERE id=?1",
                params![id, hash.as_bytes()],
            )?;
        }
        if stored.is_none() {
            continue;
        }
        let fingerprint: String = row.get(3)?;
        let Some(digest) = fingerprint.strip_prefix("bt1:") else {
            continue;
        };
        let state: Vec<u8> =
            tx.query_row("SELECT state FROM tasks WHERE id=?1", [id], |r| r.get(0))?;
        if !state.windows(10).any(|w| w == b"bt-hybrid:") {
            continue;
        }
        let mut task: TaskState = decode(state)?;
        let key = task
            .manifest
            .as_mut()
            .and_then(|m| m.bt_binding.as_mut())
            .unwrap_or(&mut task.key.fingerprint);
        if *key != format!("bt-hybrid:{digest}") {
            return Err(Error::InvalidStore);
        }
        *key = format!(
            "{}:{digest}",
            if matches!(hash, InfoHash::Sha1(_)) {
                "bt1"
            } else {
                "bt2"
            }
        );
        let meta: i64 = tx.query_row(
            "SELECT id FROM task_metadata WHERE info_hash=?1 AND fingerprint=?2",
            params![hash.as_bytes(), key.as_str()],
            |r| r.get(0),
        )?;
        tx.execute(
            "UPDATE tasks SET state=?2,metadata_id=?3 WHERE id=?1",
            params![id, encode(&task)?, meta],
        )?;
    }
    Ok(())
}

/// 旧版本只在可选统计中记录完成时间。缺失历史时保留未知时间。
pub(super) fn completion_times(tx: &Transaction<'_>) -> Result<(), Error> {
    let recognized: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('tasks') WHERE name='state')
         AND EXISTS(SELECT 1 FROM pragma_table_info('task_resume') WHERE name='metrics')",
        [],
        |r| r.get(0),
    )?;
    if !recognized {
        return Err(Error::InvalidStore);
    }
    tx.execute(
        "UPDATE tasks AS t SET state=CAST(json_set(CAST(t.state AS TEXT),
         '$.completed_at_ms', json_extract(CAST(r.metrics AS TEXT),'$.completed_at_ms')) AS BLOB)
         FROM task_resume AS r WHERE r.task=t.id
         AND CASE WHEN json_valid(CAST(r.metrics AS TEXT)) THEN
           json_type(CAST(r.metrics AS TEXT),'$.completed_at_ms')='integer'
           AND json_extract(CAST(r.metrics AS TEXT),'$.completed_at_ms') >= 0 ELSE 0 END
         AND CASE WHEN json_valid(CAST(t.state AS TEXT)) THEN json_extract(CAST(t.state AS TEXT),'$.completed')=1
         AND json_extract(CAST(t.state AS TEXT),'$.completed_at_ms') IS NULL ELSE 0 END", [])?;
    Ok(())
}
