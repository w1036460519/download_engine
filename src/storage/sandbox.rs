//! 宿主明确启用时，先修正同一应用随安装变化的 Documents 前缀，再执行常规恢复。
use super::{
    Entry, Layout, TaskState,
    database::{decode, encode},
};
use crate::Error;
use rusqlite::{Transaction, params};
use std::path::{Component, Path, PathBuf};

/// 转换宿主专有的任务输入。None 表示原字节不变。
pub type RebindInput = fn(&[u8], &Path) -> Result<Option<Vec<u8>>, Error>;

/// 仅识别完整的 iOS 应用容器路径，不改共享容器、外部卷和普通路径。
pub fn rebind_path(path: &mut PathBuf, documents: &Path) -> Result<bool, Error> {
    let Some(rest) = [
        "/private/var/mobile/Containers/Data/Application",
        "/var/mobile/Containers/Data/Application",
    ]
    .iter()
    .find_map(|prefix| path.strip_prefix(prefix).ok()) else {
        return Ok(false);
    };
    let mut parts = rest.components();
    let Some(Component::Normal(id)) = parts.next() else {
        return Ok(false);
    };
    let id = id.as_encoded_bytes();
    if id.len() != 36
        || !id.iter().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
        || parts.next() != Some(Component::Normal("Documents".as_ref()))
    {
        return Ok(false);
    }
    let relative = parts.as_path();
    if !relative
        .components()
        .all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(Error::InvalidStore);
    }
    let mut new = documents.to_owned();
    if !relative.as_os_str().is_empty() {
        new.push(relative);
    }
    if *path == new {
        return Ok(false);
    }
    // 恢复阶段会按原有规则检查缺失文件。迁移不能经已有的符号链接指向其它目录。
    let mut parent = documents.to_owned();
    for component in relative.components() {
        parent.push(component);
        match parent.symlink_metadata() {
            Ok(meta) if meta.is_symlink() => return Err(Error::InvalidStore),
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => return Err(Error::Storage),
        }
    }
    *path = new;
    Ok(true)
}

fn rebind_state(state: &mut TaskState, root: &Path) -> Result<bool, Error> {
    let mut destination = PathBuf::from(&state.key.destination);
    let mut changed = rebind_path(&mut destination, root)?;
    if changed {
        state.key.destination = destination
            .into_os_string()
            .into_string()
            .map_err(|_| Error::InvalidStore)?;
    }
    let Some(m) = &mut state.manifest else {
        return Ok(changed);
    };
    match &mut m.layout {
        Layout::Stream(path) => changed |= rebind_path(path, root)?,
        Layout::Files(entries) | Layout::Torrent { entries, .. } => {
            for entry in entries {
                if let Entry::Selected { path, .. } | Entry::Private { path, .. } = entry {
                    changed |= rebind_path(path, root)?;
                }
            }
        }
    }
    for file in m
        .parts
        .iter_mut()
        .filter_map(|part| part.file.as_mut())
        .chain(m.retained.values_mut().map(|(file, _)| file))
        .chain(m.cross_file.iter_mut())
    {
        changed |= rebind_path(&mut file.path, root)?;
    }
    // parts_dir 由 resolve_parts_dir 按任务及哈希重新绑定。
    Ok(changed)
}

pub(super) fn rebind_tasks(
    tx: &Transaction<'_>,
    root: &Path,
    input: RebindInput,
) -> Result<(), Error> {
    let mut read =
        tx.prepare("SELECT id,state,input,root,paths FROM tasks WHERE id>?1 ORDER BY id LIMIT 1")?;
    let mut files =
        tx.prepare("SELECT file_index,path FROM task_files WHERE task=?1 AND path IS NOT NULL")?;
    let mut update = tx.prepare("UPDATE task_files SET path=?3 WHERE task=?1 AND file_index=?2")?;
    let mut id = 0i64;
    loop {
        let mut rows = read.query([id])?;
        let Some(row) = rows.next()? else { break };
        id = row.get(0)?;
        let mut state: TaskState = decode(row.get(1)?)?;
        let raw: Option<Vec<u8>> = row.get(2)?;
        let mut directory: Option<String> = row.get(3)?;
        let mut paths: Option<Vec<u8>> = row.get(4)?;
        drop(rows);
        let mut changed = rebind_state(&mut state, root)?;
        let next = raw
            .as_deref()
            .map(|data| input(data, root))
            .transpose()?
            .flatten();
        changed |= next.is_some();
        if let (Some(dir), Some(data)) = (&mut directory, &mut paths) {
            let mut registered: Vec<PathBuf> = decode(std::mem::take(data))?;
            if registered.first().map(PathBuf::as_path) != Some(Path::new(dir)) {
                return Err(Error::InvalidStore);
            }
            for path in &mut registered {
                changed |= rebind_path(path, root)?;
            }
            if changed {
                *dir = registered[0]
                    .to_str()
                    .ok_or(Error::InvalidStore)?
                    .to_owned();
                *data = encode(&registered)?;
            }
        }
        if !changed {
            continue;
        }
        tx.execute(
            "UPDATE tasks SET state=?2,input=?3,root=?4,paths=?5 WHERE id=?1",
            params![id, encode(&state)?, next.or(raw), directory, paths],
        )?;
        // 只改已有归属的路径，保留未勾选项、未知长度流的实际大小和原有校验关系。
        let mut pending = Vec::new();
        let mut rows = files.query([id])?;
        while let Some(row) = rows.next()? {
            let mut path = PathBuf::from(row.get::<_, String>(1)?);
            if rebind_path(&mut path, root)? {
                pending.push((row.get::<_, i64>(0)?, path));
            }
        }
        drop(rows);
        for (index, path) in pending {
            update.execute(params![
                id,
                index,
                path.to_str().ok_or(Error::InvalidStore)?
            ])?;
        }
    }
    Ok(())
}
