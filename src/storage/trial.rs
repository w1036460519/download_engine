//! 应用入口只在宿主指定的根目录下使用 application/db/tasks.sqlite3。
use super::StorageResult;
use crate::Error;
use rusqlite::Transaction;
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(super) fn ensure_directory(dir: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    let created = {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(dir)
    };
    #[cfg(not(unix))]
    let created = fs::create_dir(dir);
    match created {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e).storage("create_dir", dir),
    }
    let meta = fs::symlink_metadata(dir).storage("metadata", dir)?;
    if !meta.is_dir() || dir.canonicalize().storage("resolve_root", dir)? != dir {
        return Err(Error::InvalidStore);
    }
    Ok(())
}

pub(super) fn application_database(root: &Path) -> Result<PathBuf, Error> {
    if !root.is_absolute() || root.to_str().is_none() {
        return Err(Error::InvalidInput);
    }
    let app = root
        .canonicalize()
        .storage("resolve_root", root)?
        .join("application");
    // 逐级创建并检查，不能通过 application 的链接在其他位置创建 db。
    ensure_directory(&app)?;
    let dir = app.join("db");
    ensure_directory(&dir)?;
    let path = dir.join("tasks.sqlite3");
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if !meta.is_file() {
                return Err(Error::InvalidStore);
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if meta.nlink() != 1 {
                    return Err(Error::InvalidStore);
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).storage("metadata", &path),
    }
    Ok(path)
}

/// 旧引擎没有 application_id。仅三张原表、已知列和外键均吻合时才能替换。
/// 识别、清空旧表与新库建表共用独占事务，不按文件名直接删除数据库或旁路文件。
pub(super) fn clear_legacy(tx: &Transaction<'_>, version: i32) -> Result<(), Error> {
    if !(1..=4).contains(&version) || !tx.query_row(
        "SELECT count(*)=3 AND sum(type='table' AND name IN ('tasks','task_files','task_extents'))=3
         FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'",
        [], |r| r.get::<_,bool>(0),
    )? {
        return Err(Error::InvalidStore);
    }
    let columns = |table| -> Result<String, Error> {
        Ok(tx.query_row(
            "SELECT coalesce(group_concat(name,','),'') FROM
             (SELECT name FROM pragma_table_xinfo(?1) ORDER BY cid)",
            [table],
            |r| r.get(0),
        )?)
    };
    let save = if version == 1 {
        "sandbox_save_path"
    } else {
        "save_path"
    };
    // v4 新建和升级两种路径的末三列顺序不同。
    let prefix = format!(
        "id,app_id,protocol,task_id,magnet_url,torrent_path,name,{save},wrapper_path,status,total_size,total_done,supports_range,download_rate_history,upload_rate_history,max_download_rate,max_upload_rate,created_at,updated_at,completed_at,last_error,"
    );
    let tasks = columns("tasks")?;
    let suffix = tasks.strip_prefix(&prefix).ok_or(Error::InvalidStore)?;
    let valid = if version == 4 {
        matches!(
            suffix,
            "failure_kind,http_status,delete_files" | "delete_files,failure_kind,http_status"
        )
    } else {
        suffix == "delete_files"
    };
    if !valid
        || columns("task_files")? != "task_id,file_index,relative_path,size,selected,segments"
        || !matches!(
            columns("task_extents")?.as_str(),
            "task_id,format_version,http_etag,http_content_length,bt_resume_blob,updated_at"
                | "task_id,format_version,http_etag,http_content_length,bt_resume_blob,btih,updated_at"
                | "task_id,format_version,http_effective_url,http_etag,http_content_length,bt_resume_blob,btih,updated_at"
        )
    {
        return Err(Error::InvalidStore);
    }
    for table in ["task_extents", "task_files"] {
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_list(?1)
             WHERE [table]='tasks' AND [from]='task_id' AND [to]='id' AND on_delete='CASCADE')",
            [table],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Error::InvalidStore);
        }
    }
    tx.execute_batch("DROP TABLE task_extents; DROP TABLE task_files; DROP TABLE tasks;")?;
    Ok(())
}
