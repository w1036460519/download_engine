//! BT 改选。旧布局一直有效到新整片、输出和归属一起提交。只在文件集合改变时搬迁槽位。
use super::{
    Database, Entry, Layout, Managed, Manifest, RecoveredTask, TaskState,
    database::{decode, encode},
    files,
    layout::OwnedFile,
    parts::Parts,
};
use crate::{Error, Protocol, controller::OperationId};
use rusqlite::{OptionalExtension, params};
use std::{
    io::{self, Read},
    path::PathBuf,
    sync::Arc,
};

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
        previous.check_versions()?;
        // 命令回放时清理上次未提交的输出，或已切换布局后尚未清理的旧整片文件。
        self.clean_selection(op)?;
        let mut created = Vec::new();
        let result = (|| {
            let mut plan = old.clone();
            self.choose_files(&mut plan, outputs, &mut created)?;
            let before = Parts::new(&old);
            let after = Parts::new(&plan);
            let repack = before.ids != after.ids;
            let mut retired = Vec::new();
            if repack {
                retired.extend(plan.cross_file.take());
                if !after.ids.is_empty() {
                    let f = plan.create_parts(id, |p| self.free_path(p))?;
                    created.push(f.clone());
                    plan.cross_file = Some(f);
                }
            }
            plan.validate(Protocol::Bt)?;
            self.conn.execute(
                "INSERT INTO staged_layouts(operation,manifest) VALUES(?1,?2)",
                params![op.1, encode(&created)?],
            )?;
            let mut units = self.units(id)?;
            let mut removed = Vec::new();
            units.retain(|u| {
                let keep = plan.slices(u.range.clone()).any(|(p, _)| p.selected);
                if !keep {
                    removed.push(u.range.start);
                }
                keep
            });
            if repack && let Some(dest) = &plan.cross_file {
                for unit in &units {
                    let r = &unit.range;
                    let Some(to) = after.offset(r)? else { continue };
                    let from = before.offset(r)?.ok_or(Error::InvalidStore)?;
                    let source = old.cross_file.as_ref().ok_or(Error::InvalidStore)?;
                    let mut reader = source.open_at(from, false)?.take(r.end - r.start);
                    let mut writer = dest.open_at(to, true)?;
                    if io::copy(&mut reader, &mut writer).map_err(|_| Error::Storage)?
                        != r.end - r.start
                    {
                        return Err(Error::FileChanged);
                    }
                }
                dest.open_at(0, true)?
                    .sync_all()
                    .map_err(|_| Error::Storage)?;
            }
            let disk = Managed::new(plan.clone(), &state.key)?;
            let mut done = 0;
            let mut ranges = Vec::with_capacity(units.len());
            for unit in &units {
                if after.offset(&unit.range)?.is_some() {
                    disk.verify(Protocol::Bt, unit, true)?;
                } else {
                    disk.inherit_unchanged(previous, unit)?;
                }
                for (part, span) in plan.slices(unit.range.clone()) {
                    if part.selected {
                        done += span.end - span.start;
                    }
                }
                ranges.push(unit.range.clone());
            }
            previous.check_versions()?;
            disk.check_versions()?;
            state.completed = done == plan.selected;
            if state.completed {
                disk.finish(None)?;
            }
            state.manifest = Some(plan.clone());
            // SQLite 提交前仅写新文件。崩溃时回放同一命令，只处理旧、新布局以外的文件。
            let tx = self.conn.transaction()?;
            tx.execute("DELETE FROM layout_claims WHERE task=?1", [id.1])?;
            if plan.single().is_none() {
                for f in plan.claims() {
                    tx.execute(
                        "INSERT INTO layout_claims(task,path,identity) VALUES(?1,?2,?3)",
                        params![id.1, f.path.to_str(), encode(&f.identity)?],
                    )?;
                }
            }
            for start in removed {
                tx.execute(
                    "DELETE FROM units WHERE task=?1 AND start=?2",
                    params![id.1, start.to_be_bytes()],
                )?;
            }
            tx.execute(
                "UPDATE tasks SET state=?1 WHERE id=?2",
                params![encode(&state)?, id.1],
            )?;
            tx.execute(
                "UPDATE staged_layouts SET manifest=?1 WHERE operation=?2",
                params![encode(&retired)?, op.1],
            )?;
            tx.commit()?;
            Ok(RecoveredTask {
                state,
                ranges,
                managed: Some(Arc::new(disk)),
            })
        })();
        if result.is_err() {
            for f in created {
                let _ = f.unlink();
            }
        } else if self.clean_selection(op).is_err() {
            crate::bt::bt_log!("parts.cleanup_pending task={}", id.1);
        }
        result
    }

    fn clean_selection(&self, op: OperationId) -> Result<(), Error> {
        let pending: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT manifest FROM staged_layouts WHERE operation=?1",
                [op.1],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(raw) = pending {
            for file in decode::<Vec<OwnedFile>>(raw)? {
                self.free_path(&file.path)?;
                file.unlink()?;
            }
            self.conn
                .execute("DELETE FROM staged_layouts WHERE operation=?1", [op.1])?;
        }
        Ok(())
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
                        if !file.check()? {
                            return Err(Error::FileChanged);
                        }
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
