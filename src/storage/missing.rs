//! 先确认所有输出的父目录均可访问，再撤销缺失项的记录，最后才允许补建空文件。
//! 如果在数据库提交和建文件之间中断，下次调度仍能识别缺失项，不会信任新空文件。
use super::{Database, Manifest, RecoveryError, TaskState, layout::OwnedFile, parts::Parts};
use crate::Error;
use rusqlite::params;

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

        let paths: std::collections::HashSet<_> = missing.iter().map(|f| &f.path).collect();
        if manifest.stream() {
            state.completed = false;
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
            for unit in self.units(state.id)? {
                // 任何一个已选输出缺失，就撤销覆盖它的整个单元。未选文件不影响位图。
                if (lost_parts && parts.record(&unit.range)?.is_some())
                    || manifest.slices(unit.range.clone()).any(|(part, _)| {
                        part.file.as_ref().is_some_and(|f| paths.contains(&f.path))
                    })
                {
                    invalid.push(unit.range.start);
                }
            }
            if !invalid.is_empty() {
                state.completed = false;
                let tx = self.conn.transaction()?;
                {
                    let mut delete = tx.prepare("DELETE FROM units WHERE task=?1 AND start=?2")?;
                    for start in invalid {
                        delete.execute(params![state.id.1, start.to_be_bytes()])?;
                    }
                }
                Self::write_tasks(&tx, std::slice::from_ref(state))?;
                tx.commit()?;
            }
        }
        // 只在已登记的父目录独占创建，若检查后路径已被其他人占据，保留现场。
        for file in missing {
            OwnedFile::create(file.path.clone()).map_err(output_error)?;
        }
        Ok(())
    }
}
