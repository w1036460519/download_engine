//! 改选只接收原始文件编号和用户看到的版本，宿主不需要推导或提交本地文件路径。
use super::{Error, Protocol, Record, Service, Source, TaskId, Torrent, decode, imports};
use crate::outputs;
use download_kernel::controller::{BtOutputs, Command, OperationId};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    task_id: TaskId,
    expected: OperationId,
    selected: Vec<usize>,
}

impl Service {
    async fn selection_source(
        &self,
        id: TaskId,
    ) -> Result<Option<(Torrent, PathBuf, BtOutputs)>, Error> {
        let m = self.kernel.management();
        let view = m.snapshot(id).await?;
        if view.task.protocol != Protocol::Bt {
            return Err(Error::Unsupported);
        }
        if view.layout_revision.is_none() {
            return Ok(None);
        }
        let data = m.task_input(id).await?.ok_or(Error::InvalidStore)?;
        let record: Record = serde_json::from_slice(&data).map_err(|_| Error::InvalidStore)?;
        let meta = self.task_torrent(id, &record.source).await?;
        let directory = match record.source {
            Source::ImportedTorrent(r) => r.directory,
            Source::PublicMagnet { directory, .. } => directory,
            _ => return Err(Error::InvalidStore),
        };
        Ok(Some((meta, directory, m.bt_outputs(id).await?)))
    }

    pub(in crate::api) async fn selection(&self, id: TaskId) -> Result<Value, Error> {
        let _guard = self.adding.lock().await;
        let Some((meta, _, layout)) = self.selection_source(id).await? else {
            return Ok(Value::Null);
        };
        let mut data = Self::file_list(&meta, Some(&layout.outputs))?;
        data["task_id"] = json!(id);
        data["layout_revision"] = json!(layout.layout_revision);
        data.as_object_mut()
            .ok_or(Error::InvalidStore)?
            .remove("outputs");
        Ok(data)
    }

    pub(in crate::api) async fn change_selection(&self, body: &[u8]) -> Result<Value, Error> {
        let Update {
            task_id,
            expected,
            selected,
        } = decode(body)?;
        let _guard = self.adding.lock().await;
        self.reselect_locked(task_id, Some(expected), selected)
            .await
    }
    pub(super) async fn reselect_locked(
        &self,
        task_id: TaskId,
        revision: Option<OperationId>,
        selected: Vec<usize>,
    ) -> Result<Value, Error> {
        let (meta, directory, layout) =
            self.selection_source(task_id).await?.ok_or(Error::Stale)?;
        let expected = layout.layout_revision;
        if revision.is_some_and(|v| v != expected) {
            return Err(Error::Stale);
        }
        let flags = imports::selection_flags(&meta, &selected)?;
        if flags
            .iter()
            .copied()
            .eq(layout.outputs.iter().map(Option::is_some))
        {
            return Ok(Value::Null);
        }
        let files = imports::real_paths(&meta);
        let outputs = tokio::task::spawn_blocking(move || {
            outputs::reselect(directory, files, flags, layout.outputs)
        })
        .await
        .map_err(|_| Error::Closed)??;
        let op = self
            .kernel
            .management()
            .submit(Command::SelectBt {
                task: task_id,
                expected: Some(expected),
                outputs,
            })
            .await?;
        op.wait().await?;
        self.changes.lock().await.notify(task_id);
        Ok(Value::Null)
    }
}
