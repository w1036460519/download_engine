//! 清单描述协议布局，task_files 单独登记真实文件归属与选择。两者必须一致才能访问输出。
use super::Database;
use crate::{Error, TaskId, storage::Manifest};
use rusqlite::{Connection, params};
use std::path::Path;

struct FileRow<'a> {
    index: i64,
    path: Option<&'a Path>,
    offset: u64,
    size: Option<u64>,
    selected: bool,
}

fn rows(manifest: &Manifest) -> impl Iterator<Item = FileRow<'_>> {
    // 保留旧版整片文件的路径独占权，不占用真实文件的编号。
    let legacy = manifest.cross_file.as_ref().map(|file| FileRow {
        index: -1,
        path: Some(&file.path),
        offset: 0,
        size: None,
        selected: false,
    });
    let files = manifest
        .parts
        .iter()
        .enumerate()
        .filter(|(_, part)| part.file.is_some() || part.skipped)
        .enumerate()
        .map(move |(index, (position, part))| {
            let file = part
                .file
                .as_ref()
                .or_else(|| manifest.retained.get(&position).map(|(f, _)| f));
            FileRow {
                index: index as i64,
                path: file.map(|f| f.path.as_path()),
                offset: part.span.start,
                size: (!manifest.stream()).then_some(part.span.end - part.span.start),
                selected: part.selected,
            }
        });
    legacy.into_iter().chain(files)
}

impl Database {
    pub(crate) fn first_output(&self, id: TaskId) -> Result<std::path::PathBuf, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let path: String = self.conn.query_row(
            "SELECT path FROM task_files WHERE task=?1 AND selected=1 ORDER BY file_index LIMIT 1",
            [id.1],
            |r| r.get(0),
        )?;
        Ok(path.into())
    }

    pub(crate) fn archived_media(
        &self,
        id: TaskId,
        path: &Path,
        offset: u64,
    ) -> Result<u64, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        use rusqlite::OptionalExtension;
        let size = self
            .conn
            .query_row(
                "SELECT size FROM task_files WHERE task=?1 AND path=?2 AND selected=1",
                params![id.1, path.to_str().ok_or(Error::InvalidInput)?],
                |r| r.get::<_, [u8; 8]>(0),
            )
            .optional()?
            .ok_or(Error::Stale)?;
        u64::from_be_bytes(size)
            .checked_sub(offset)
            .filter(|&n| n > 0)
            .ok_or(Error::InvalidInput)
    }

    pub(crate) fn check_owned(
        &self,
        paths: Vec<std::path::PathBuf>,
        mut owned: Vec<bool>,
    ) -> Result<Vec<bool>, Error> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM task_files WHERE path=?1 OR (path>=?2 AND path<?3))",
        )?;
        for (path, flag) in paths.iter().zip(&mut owned) {
            if *flag {
                continue;
            }
            let path = path.to_str().ok_or(Error::InvalidInput)?;
            let prefix = format!(
                "{}{}",
                path.trim_end_matches(std::path::MAIN_SEPARATOR),
                std::path::MAIN_SEPARATOR
            );
            let mut upper = prefix.clone();
            upper.pop();
            upper.push((std::path::MAIN_SEPARATOR as u8 + 1) as char);
            *flag = stmt.query_row(params![path, prefix, upper], |row| row.get(0))?;
        }
        Ok(owned)
    }

    pub(crate) fn list_inputs(
        &self,
        ids: Option<Vec<TaskId>>,
    ) -> Result<Vec<crate::controller::ListInput>, Error> {
        use crate::controller::ListInput;
        let mut sql = String::from("SELECT t.id,t.input,
            (SELECT path FROM task_files f WHERE f.task=t.id AND f.file_index>=0 AND f.selected=1 ORDER BY file_index LIMIT 1)
            FROM tasks t WHERE t.input IS NOT NULL");
        let mut args = Vec::new();
        if let Some(ids) = ids {
            if ids.iter().any(|id| id.0 != self.namespace) {
                return Err(Error::Missing);
            }
            sql.push_str(" AND t.id IN (SELECT value FROM json_each(?1))");
            args.push(
                serde_json::to_string(&ids.into_iter().map(|id| id.1).collect::<Vec<_>>())
                    .map_err(|_| Error::InvalidInput)?,
            );
        }
        let mut stmt = self.conn.prepare_cached(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), |r| {
            Ok(ListInput {
                id: TaskId(self.namespace, r.get(0)?),
                input: r.get(1)?,
                first: r.get::<_, Option<String>>(2)?.map(Into::into),
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// 已完成文件的已校验长度等于文件大小。取消选择后仍登记的路径不能展示。
    pub(crate) fn completed_files(
        &self,
        id: TaskId,
        summary: crate::storage::Archived,
    ) -> Result<crate::controller::BtOutputs, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let mut layout = crate::controller::BtOutputs {
            task_id: id,
            layout_revision: summary.view.layout_revision.ok_or(Error::Conflict)?,
            outputs: vec![],
            verified_bytes: vec![],
            lengths: vec![],
            file_ids: vec![],
        };
        let mut stmt = self.conn.prepare_cached(
            "SELECT file_index, CASE WHEN selected THEN path END, size,offset
             FROM task_files WHERE task=?1 AND file_index>=0 ORDER BY file_index",
        )?;
        let mut rows = stmt.query([id.1])?;
        let mut end = 0;
        let mut padding = 0;
        let mut selected = 0u64;
        while let Some(row) = rows.next()? {
            let index = layout.outputs.len();
            let start = u64::from_be_bytes(row.get(3)?);
            if row.get::<_, i64>(0)? != index as i64 || start < end {
                return Err(Error::InvalidStore);
            }
            // v1 显式填充恰好到片尾，两个相邻真实文件之间至多一段。v2 文件树不计对齐区。
            if summary.explicit_padding && start > end {
                padding += 1;
            }
            let path: Option<String> = row.get(1)?;
            let size = u64::from_be_bytes(row.get(2)?);
            end = start.checked_add(size).ok_or(Error::InvalidStore)?;
            if path.is_some() {
                selected = selected.checked_add(size).ok_or(Error::InvalidStore)?;
            }
            layout.file_ids.push(index + padding);
            layout.lengths.push(size);
            layout.verified_bytes.push(path.as_ref().map(|_| size));
            layout.outputs.push(path.map(Into::into));
        }
        if Some(selected) != summary.view.task.selected_size || layout.outputs.is_empty() {
            return Err(Error::InvalidStore);
        }
        Ok(layout)
    }

    /// 仅在建档、绑定种子、改选文件及迁移时替换清单，进度更新不重写所有路径。
    pub(in crate::storage) fn save_files(
        conn: &Connection,
        id: TaskId,
        manifest: &Manifest,
    ) -> Result<(), Error> {
        conn.execute("DELETE FROM task_files WHERE task=?1", [id.1])?;
        let mut add = conn.prepare_cached(
            "INSERT INTO task_files(task,file_index,path,offset,size,selected)
             VALUES(?1,?2,?3,?4,?5,?6)",
        )?;
        for row in rows(manifest) {
            let path = row
                .path
                .map(|p| p.to_str().ok_or(Error::InvalidInput))
                .transpose()?;
            add.execute(params![
                id.1,
                row.index,
                path,
                row.offset.to_be_bytes(),
                row.size.map(u64::to_be_bytes),
                row.selected
            ])?;
        }
        Ok(())
    }

    pub(in crate::storage) fn validate_claims(
        &self,
        id: TaskId,
        manifest: &Manifest,
    ) -> Result<(), Error> {
        if manifest
            .parts_dir
            .as_ref()
            .is_some_and(|dir| dir.parent() != Some(self.parts_root.as_path()))
        {
            return Err(Error::InvalidStore);
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT file_index,path,offset,size,selected FROM task_files WHERE task=?1 ORDER BY file_index"
        )?;
        let mut files = stmt.query([id.1])?;
        for expected in rows(manifest) {
            let row = files.next()?.ok_or(Error::InvalidStore)?;
            let path: Option<String> = row.get(1)?;
            if row.get::<_, i64>(0)? != expected.index
                || path.as_deref().map(Path::new) != expected.path
                || row.get::<_, [u8; 8]>(2)? != expected.offset.to_be_bytes()
                || (!manifest.stream()
                    && row.get::<_, Option<[u8; 8]>>(3)? != expected.size.map(u64::to_be_bytes))
                || row.get::<_, bool>(4)? != expected.selected
            {
                return Err(Error::InvalidStore);
            }
        }
        if files.next()?.is_some() {
            return Err(Error::InvalidStore);
        }
        Ok(())
    }
}
