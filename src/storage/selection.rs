//! BT 改选只变更输出归属与有效片。整片文件按首次选中创建，后续改选不移动或删除记录。
use super::{
    Database, Entry, Layout, Managed, Manifest, RecoveredTask, TaskState, database::encode, files,
    layout::OwnedFile,
};
use crate::{Error, Protocol, controller::OperationId};
use rusqlite::params;
use std::{path::PathBuf, sync::Arc};

impl Database {
    pub fn reselect(
        &mut self,
        op: OperationId,
        mut state: TaskState,
        previous: &Managed,
        outputs: Vec<Option<PathBuf>>,
    ) -> Result<RecoveredTask, Error> {
        let id = state.id;
        if op.0 != self.namespace || id.0 != self.namespace || state.key.protocol != Protocol::Bt {
            return Err(Error::InvalidInput);
        }
        let old = state.manifest.take().ok_or(Error::InvalidStore)?;
        self.validate_claims(id, &old)?;
        let mut created = Vec::new();
        let mut directories = super::directories::SelectionDirectories::default();
        let result = (|| {
            let mut plan = old.clone();
            plan.revision = Some(op);
            let paths = directories.prepare(&self.conn, id, &outputs)?;
            self.choose_files(&mut plan, outputs, &mut created)?;
            plan.set_parts_dir(id, &self.parts_root, None)?;
            plan.validate(Protocol::Bt)?;
            let mut removed = Vec::new();
            let disk = previous.reselected(plan.clone(), &state.key)?;
            let mut done = 0;
            let mut ranges = Vec::new();
            for unit in self.restored_units(id, None)? {
                let unit = unit?;
                if !plan.slices(unit.range.clone()).any(|(p, _)| p.selected) {
                    removed.push(unit.range.start);
                    continue;
                }
                if disk.is_crossing(&unit.range)? {
                    disk.verify(Protocol::Bt, &unit, None)?;
                } else {
                    disk.inherit_unchanged(previous, &unit)?;
                }
                for (part, span) in plan.slices(unit.range.clone()) {
                    if part.selected {
                        done += span.end - span.start;
                    }
                }
                ranges.push(unit.range);
            }
            state.completed = done == plan.selected;
            if state.completed {
                state
                    .completed_at_ms
                    .get_or_insert_with(crate::task::now_ms);
            } else {
                state.completed_at_ms = None;
            }
            state.manifest = Some(plan.clone());
            // 目录、文件清单、有效片和选择状态一并提交。
            let tx = self.conn.transaction()?;
            if let Some(paths) = paths {
                tx.execute(
                    "UPDATE tasks SET paths=?1 WHERE id=?2",
                    params![paths, id.1],
                )?;
            }
            Self::save_files(&tx, id, &plan)?;
            Self::remove_progress(&tx, id, &removed)?;
            tx.execute(
                "UPDATE tasks SET state=?1 WHERE id=?2",
                params![encode(&state)?, id.1],
            )?;
            tx.commit()?;
            Ok(RecoveredTask {
                state,
                ranges,
                managed: Some(Arc::new(disk)),
                blocked: None,
            })
        })();
        if result.is_err() {
            for f in created {
                let _ = f.unlink();
            }
            directories.rollback();
        }
        result
    }

    fn choose_files(
        &self,
        plan: &mut Manifest,
        outputs: Vec<Option<PathBuf>>,
        created: &mut Vec<OwnedFile>,
    ) -> Result<(), Error> {
        let Layout::Torrent { entries, .. } = &mut plan.layout else {
            return Err(Error::Unsupported);
        };
        if !outputs.iter().any(Option::is_some) {
            return Err(Error::InvalidInput);
        }
        let mut paths = outputs.into_iter();
        plan.selected = 0;
        for (index, (entry, part)) in entries.iter_mut().zip(&mut plan.parts).enumerate() {
            if matches!(entry, Entry::Padding(_)) {
                continue;
            }
            let length = part.span.end - part.span.start;
            if let Some(path) = paths.next().ok_or(Error::InvalidInput)? {
                let canonical = files::canonical(&path)?;
                if let Some(old) = &part.file {
                    if old.path != canonical || !old.check()? {
                        return Err(Error::Conflict);
                    }
                } else {
                    let retained = plan.retained.remove(&index);
                    part.share = retained.as_ref().is_none_or(|(_, share)| *share);
                    let existing = retained
                        .map(|(file, _)| file)
                        .filter(|f| f.path == canonical);
                    if let Some(file) = existing {
                        // 原清单仍拥有该路径，改选失败时不能把它当作新建文件删除。
                        file.restore_missing()?;
                        part.file = Some(file);
                    } else {
                        self.free_path(&canonical)?;
                        let file = OwnedFile::create(canonical)?;
                        created.push(file.clone());
                        part.file = Some(file);
                    }
                }
                part.skipped = false;
                part.selected = true;
                plan.selected += length;
                *entry = Entry::Selected {
                    path,
                    length,
                    share: part.share,
                };
            } else {
                if let Some(file) = part.file.take() {
                    plan.retained.insert(index, (file, part.share));
                }
                part.skipped = true;
                part.selected = false;
                part.share = false;
                *entry = Entry::Skip(length);
            }
        }
        if paths.next().is_some() {
            return Err(Error::InvalidInput);
        }
        Ok(())
    }
}
