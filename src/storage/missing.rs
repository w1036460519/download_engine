//! 先确认所有输出的父目录均可访问，再撤销缺失项的记录，最后才允许补建空文件。
//! 如果在数据库提交和建文件之间中断，下次调度仍能识别缺失项，不会信任新空文件。
use super::{
    Database, Managed, Manifest, RecoveryError, StorageResult, TaskState, files, layout::OwnedFile,
    parts::Parts, units::LayoutCheck,
};
use crate::Error;
use std::collections::HashSet;

fn output_error(error: Error) -> RecoveryError {
    match error {
        Error::FileChanged | Error::Conflict => {
            RecoveryError::Blocked(super::RecoveryBlock::Output)
        }
        error => RecoveryError::output(error),
    }
}

impl Database {
    pub(super) fn reset_missing(
        &mut self,
        state: &mut TaskState,
        manifest: &Manifest,
        meta: Option<std::sync::Arc<crate::bt::Torrent>>,
    ) -> Result<(), RecoveryError> {
        let mut missing = Vec::new();
        for file in manifest.files() {
            if !file.check_for_resume()? {
                missing.push(file);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }

        let paths: HashSet<_> = missing.iter().map(|f| &f.path).collect();
        let mut rebuilt = Vec::new();
        if manifest.stream() {
            state.completed = false;
            state.completed_at_ms = None;
            state.stream_end = None;
            state.http_length = None;
            self.revoke(state)?;
        } else {
            let parts = Parts::new(manifest);
            let lost_parts = manifest
                .cross_file
                .as_ref()
                .is_some_and(|f| paths.contains(&f.path));
            let mut invalid = Vec::new();
            let mut repair = Vec::new();
            let layout = meta.map(|t| (state.size, t));
            for unit in self.restored_units(state.id, layout)? {
                let unit = unit?;
                let crossing = parts.record(&unit.range)?.is_some();
                if lost_parts && crossing {
                    invalid.push(unit.range.start);
                } else if manifest
                    .slices(unit.range.clone())
                    .any(|(part, _)| part.file.as_ref().is_some_and(|f| paths.contains(&f.path)))
                {
                    if crossing {
                        repair.push(unit);
                    } else {
                        invalid.push(unit.range.start);
                    }
                }
            }
            if !repair.is_empty() {
                // 只从已置位的整片补写。先写同目录临时文件，避免中断后把空文件误认成已恢复。
                let mut plan = manifest.clone();
                for part in &mut plan.parts {
                    if let Some(file) = &mut part.file
                        && paths.contains(&file.path)
                    {
                        let parent = file.path.parent().ok_or(Error::InvalidStore)?;
                        let temporary = tempfile::NamedTempFile::new_in(parent)
                            .storage("rebuild_output", &file.path)
                            .map_err(output_error)?
                            .into_temp_path();
                        let target = std::mem::replace(&mut file.path, temporary.to_path_buf());
                        rebuilt.push((temporary, target));
                    } else if part.selected {
                        // 这次只补写缺失的文件。与它共用一片的其他输出可能已经被用户改动。
                        part.file = None;
                        part.selected = false;
                        part.skipped = true;
                    }
                }
                let disk = Managed::open(plan, &state.key, LayoutCheck::Resume, None)
                    .map_err(output_error)?;
                for unit in repair {
                    match disk.verify(state.key.protocol, &unit, None) {
                        Ok(()) => {}
                        Err(Error::NotVerified) => invalid.push(unit.range.start),
                        Err(error) => return Err(output_error(error)),
                    }
                }
            }
            if !invalid.is_empty() {
                state.completed = false;
                state.completed_at_ms = None;
                let tx = self.conn.transaction()?;
                Self::remove_progress(&tx, state.id, &invalid)?;
                Self::write_tasks(&tx, std::slice::from_ref(state))?;
                tx.commit()?;
            }
        }
        if !rebuilt.is_empty() {
            for (temporary, target) in rebuilt {
                temporary
                    .persist_noclobber(&target)
                    .map_err(|error| error.error)
                    .storage("restore_output", &target)
                    .map_err(output_error)?;
                files::sync_parent(&target).map_err(output_error)?;
            }
            return Ok(());
        }
        // 只在已登记的父目录独占创建，若检查后路径已被其他人占据，保留现场。
        for file in missing {
            OwnedFile::create(file.path.clone()).map_err(output_error)?;
        }
        Ok(())
    }
}
