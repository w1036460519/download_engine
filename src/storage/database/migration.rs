//! v7/v8 仅恢复表名称不同。校验、复制、旧表清理在同一个独占事务内完成。
use super::{Database, VERSION, decode, encode};
use crate::{
    Error, TaskId,
    bt::{Torrent, catalog::Hashes},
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
        let hashes = Hashes {
            v1: row.get(1)?,
            v2: row.get(2)?,
        };
        let bytes: Vec<u8> = row.get(3)?;
        let torrent = Torrent::parse(&bytes).map_err(|_| Error::InvalidStore)?;
        if torrent.catalog_hashes() != hashes || !torrent.trackers().is_empty() {
            return Err(Error::InvalidStore);
        }
        tx.execute(
            "INSERT INTO task_metadata(id,v1,v2,exchange,fingerprint) VALUES(?1,?2,?3,?4,?5)",
            params![id, hashes.v1, hashes.v2, bytes, torrent.fingerprint()],
        )?;
    }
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
