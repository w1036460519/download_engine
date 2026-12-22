//! 仅在授权管理端请求展示数据时取回链接。常规状态和事件不携带路径或来源。
use super::{Error, Magnet, Record, Service, Source, TaskId, Torrent, bt_error};
use crate::api::{status, value};
use download_kernel::runtime::TaskStatus;
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path};

// 列表不能重新访问下载卷。Windows 上 canonicalize 可能给已登记路径加扩展前缀。
fn relative_output<'a>(file: &'a Path, root: &Path) -> Result<&'a Path, Error> {
    if let Ok(relative) = file.strip_prefix(root) {
        return Ok(relative);
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let mut a = file.components();
        let mut b = root.components();
        if let (Some(Component::Prefix(x)), Some(Component::Prefix(y))) = (a.next(), b.next()) {
            let same = match (x.kind(), y.kind()) {
                (Prefix::VerbatimDisk(x), Prefix::Disk(y)) => x == y,
                (Prefix::VerbatimUNC(x, s), Prefix::UNC(y, t)) => x == y && s == t,
                _ => false,
            };
            if same {
                return a
                    .as_path()
                    .strip_prefix(b.as_path())
                    .map_err(|_| Error::InvalidStore);
            }
        }
    }
    Err(Error::InvalidStore)
}

fn invalid_source(row: &mut Value, id: TaskId) {
    row["state"] = json!("Failed");
    row["failure_kind"] = json!("source");
    row["display"] =
        json!({"name":format!("任务 #{}",id.sequence()),"path":"","directory":false,"created":0});
}

impl Service {
    /// 改选与详情共用已登记的元数据，均不重新读取导入种子原件。
    pub(super) async fn task_torrent(&self, id: TaskId, source: &Source) -> Result<Torrent, Error> {
        match source {
            Source::ImportedTorrent(r) => {
                self.kernel
                    .management()
                    .restore_import(id, r.request.clone())
                    .await
            }
            Source::PublicMagnet { uri, .. } => {
                self.cached_torrent(&Magnet::parse(uri).map_err(bt_error)?)
                    .await
            }
            _ => Err(Error::InvalidStore),
        }
    }

    async fn decorate(
        &self,
        row: &mut Value,
        task: TaskStatus,
        record: Record,
        detail: bool,
    ) -> Result<(), Error> {
        let id = task.id;
        let mut display = json!({"created":record.created,"directory":false});
        let m = self.kernel.management();
        let output = match &record.source {
            Source::Http { url, .. } => {
                display["link"] = json!(url);
                Some(self.kernel.http_output(id).await?)
            }
            Source::Ed2k { link, .. } => {
                display["link"] = json!(link);
                Some(m.ed2k_output(id).await?)
            }
            Source::ImportedTorrent(request) => {
                display["key"] = json!(request.fingerprint);
                display["name"] = json!(request.name);
                display["path"] = json!(request.directory);
                None
            }
            Source::PublicMagnet { uri, directory } => {
                display["link"] = json!(uri);
                display["name"] = json!(download_kernel::link::parse(uri)?.name);
                display["path"] = json!(directory);
                None
            }
        };
        if let Some(path) = output {
            display["path"] = json!(path.parent().ok_or(Error::InvalidStore)?);
            display["name"] = json!(
                path.file_name()
                    .and_then(|s| s.to_str())
                    .ok_or(Error::InvalidStore)?
            );
        } else if let Some(revision) = task.view.layout_revision {
            let layout = m.bt_outputs(id).await?;
            if layout.layout_revision != revision {
                return Err(Error::Stale);
            }
            let root = Path::new(display["path"].as_str().ok_or(Error::InvalidStore)?);
            let first = layout
                .outputs
                .iter()
                .flatten()
                .next()
                .ok_or(Error::InvalidStore)?;
            let mut parts = relative_output(first, root)?.components();
            let name = parts
                .next()
                .and_then(|c| c.as_os_str().to_str())
                .ok_or(Error::InvalidStore)?;
            display["directory"] = json!(parts.next().is_some());
            display["name"] = json!(name);
            if detail {
                // v2 的内部对齐区不占种子文件编号。按原始文件树计算一次，改选仍可复用。
                let cached = self.file_specs.lock().await.get(&id).cloned();
                let specs = if let Some(specs) = cached {
                    specs
                } else {
                    let meta = self.task_torrent(id, &record.source).await?;
                    let specs: std::sync::Arc<[(usize, u64)]> = meta
                        .files()
                        .iter()
                        .enumerate()
                        .filter(|(_, f)| !f.padding)
                        .map(|(i, f)| (i, f.length))
                        .collect();
                    self.file_specs.lock().await.insert(id, specs.clone());
                    specs
                };
                if specs.len() != layout.outputs.len() {
                    return Err(Error::InvalidStore);
                }
                let (ids, lengths): (Vec<_>, Vec<_>) = specs.iter().copied().unzip();
                display["outputs"] = value(layout.outputs)?;
                display["verified_bytes"] = value(layout.verified_bytes)?;
                display["file_ids"] = value(ids)?;
                display["lengths"] = value(lengths)?;
            }
        }
        if detail && let Some(result) = self.tracker_updates.lock().await.get(&id) {
            display["tracker_update"] = result.clone();
        }
        if self.unavailable.lock().await.contains(&id) {
            row["state"] = json!("Failed");
            row["failure_kind"] = json!("source");
        }
        row["display"] = display;
        Ok(())
    }

    pub(in crate::api) async fn list_display(&self) -> Result<Value, Error> {
        let _guard = self.adding.lock().await;
        let rows = self.kernel.task_list().await?;
        let mut inputs: HashMap<_, _> = self
            .kernel
            .management()
            .task_inputs()
            .await?
            .into_iter()
            .collect();
        let mut result = Vec::with_capacity(rows.len());
        for task in rows {
            let mut row = status::summary(task)?;
            let record = inputs
                .remove(&task.id)
                .and_then(|b| serde_json::from_slice(&b).ok());
            let status = match record {
                Some(record) => self.decorate(&mut row, task, record, false).await,
                None => Err(Error::InvalidStore),
            };
            if let Err(error) = status {
                if self.kernel.management().snapshot(task.id).await == Err(Error::Missing) {
                    continue;
                }
                if !matches!(
                    error,
                    Error::InvalidStore | Error::InvalidInput | Error::Missing
                ) {
                    return Err(error);
                }
                // 单条来源损坏不能让整个列表消失，仍允许按实例移除。
                invalid_source(&mut row, task.id);
            }
            result.push(row);
        }
        Ok(Value::Array(result))
    }

    pub(in crate::api) async fn inspect(&self, id: TaskId, display: bool) -> Result<Value, Error> {
        let result = async {
            let task = self.kernel.task_status(id).await?;
            let mut row = self.detail(task).await?;
            if display {
                let record = self
                    .kernel
                    .management()
                    .task_input(id)
                    .await?
                    .and_then(|data| serde_json::from_slice(&data).ok());
                let result = match record {
                    Some(record) => self.decorate(&mut row, task, record, true).await,
                    None => Err(Error::InvalidStore),
                };
                match result {
                    Ok(()) => {}
                    Err(Error::InvalidStore | Error::InvalidInput) => invalid_source(&mut row, id),
                    Err(Error::Missing) => {
                        self.kernel.management().snapshot(id).await?;
                        invalid_source(&mut row, id);
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(row)
        }
        .await;
        // 只有任务本身已不存在才返回空。缺失元数据、数据库错误和暂时不可用不能被当成删除。
        match result {
            Err(Error::Missing)
                if self.kernel.management().snapshot(id).await == Err(Error::Missing) =>
            {
                Ok(Value::Null)
            }
            other => other,
        }
    }
}
