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
