mod context;
use context::TaskContext;
mod display;
mod duplicate;
mod imports;
mod input;
mod selection;
use super::{Service, decode, value};
use crate::sources::{self, DISK};
use download_kernel::controller::TaskInput;
use download_kernel::{
    Direction, Error, Protocol, TaskId,
    bt::{BtError, Magnet, Torrent},
    ed2k::{Ed2kError, Link},
    http::HttpError,
    runtime::{BtSource, BtState},
};
use input::Record;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Source<E = String, B = String> {
    Http { url: String, output: PathBuf },
    Ed2k { link: E, output: PathBuf },
    ImportedTorrent(imports::ImportRequest),
    PublicMagnet { uri: B, directory: PathBuf },
}

pub(super) fn http_error(error: HttpError) -> Error {
    match error {
        HttpError::Kernel(e) => e,
        HttpError::Policy => Error::Blocked,
        _ => Error::InvalidInput,
    }
}

fn bt_error(error: BtError) -> Error {
    match error {
        BtError::Kernel(e) => e,
        BtError::Private => Error::Blocked,
        BtError::Unsupported => Error::Unsupported,
        _ => Error::InvalidInput,
    }
}

impl Service {
    /// 只查询已提交的初始来源。空结果不触发创建，也不包含其他任务的来源信息。
    pub(super) async fn lookup(&self, body: &[u8]) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Lookup {
            source: Source,
        }
        let context = TaskContext::from_source(decode::<Lookup>(body)?.source)?;
        match context.find(&self.kernel.management()).await? {
            Some(id) => self.added(context.kind(), id).await,
            None => Ok(Value::Null),
        }
    }

    async fn attach(
        &self,
        source: TaskContext,
        existing: Option<TaskId>,
        paused: bool,
        announce_after_complete: Option<bool>,
        input: Option<TaskInput>,
        replace: Option<TaskId>,
        torrent: Option<Torrent>,
    ) -> Result<TaskId, Error> {
        let id = match source {
            Source::ImportedTorrent(request) => {
                return self
                    .attach_import(
                        request,
                        existing,
                        paused,
                        announce_after_complete,
                        input,
                        replace,
                        torrent,
                    )
                    .await;
            }
            Source::Http { url, output } => {
                let t = match existing {
                    Some(id) => self.kernel.restore_http(id, &url, DISK).await,
                    None => {
                        self.kernel
                            .add_http_with_input(
                                &url,
                                output,
                                DISK,
                                paused,
                                input.ok_or(Error::InvalidInput)?,
                            )
                            .await
                    }
                }
                .map_err(http_error)?;
                t.id()
            }
            Source::Ed2k { link, output } => {
                let cfg = self.sources.ed2k.clone().ok_or(Error::Unsupported)?;
                let link = *link.parsed;
                let t = match existing {
                    Some(id) => self.kernel.restore_ed2k(id, link, output, cfg).await,
                    None => {
                        self.kernel
                            .add_ed2k_with_input(
                                link,
                                output,
                                cfg,
                                paused,
                                input.ok_or(Error::InvalidInput)?,
                            )
                            .await
                    }
                }
                .map_err(|error| match error {
                    Ed2kError::Kernel(e) => e,
                    _ => Error::InvalidInput,
                })?;
                t.id()
            }
            Source::PublicMagnet { uri, directory } => {
                let magnet = *uri.parsed;
                let source = if let Some(id) = existing
                    && self
                        .kernel
                        .management()
                        .snapshot(id)
                        .await?
                        .task
                        .selected_size
                        .is_some()
                {
                    let torrent = Box::new(self.cached_torrent(&magnet).await?);
                    let outputs = self.kernel.management().bt_outputs(id).await?.outputs;
                    BtSource::BoundMagnet {
                        magnet,
                        directory: directory.clone(),
                        entries: sources::entries(&torrent, outputs)?,
                        torrent,
                    }
                } else {
                    BtSource::PublicMagnet {
                        magnet,
                        directory: directory.clone(),
                    }
                };
                let cfg = self.sources.public.clone().ok_or(Error::Unsupported)?;
                let pending = matches!(source, BtSource::PublicMagnet { .. });
                if let Some(old) = replace {
                    let target = directory.clone();
                    tokio::task::spawn_blocking(move || crate::outputs::checked_parent(target))
                        .await
                        .map_err(|_| Error::Closed)??;
                    self.retire_bt(old).await?;
                }
                let t = match existing {
                    Some(id) => {
                        self.kernel
                            .restore_bt_with_announce(id, source, cfg, announce_after_complete)
                            .await
                    }
                    None => {
                        self.kernel
                            .add_bt_with_input(
                                source,
                                cfg,
                                paused,
                                announce_after_complete.unwrap_or(true),
                                input.ok_or(Error::InvalidInput)?,
                            )
                            .await
                    }
                }
                .map_err(bt_error)?;
                let id = t.id();
                if pending {
                    let mut magnets = self.magnets.lock().await;
                    magnets.retain(|_, t| {
                        !matches!(
                            t.state(),
                            BtState::Closed | BtState::Removed | BtState::Failed(_)
                        )
                    });
                    magnets.insert(id, t);
                    drop(magnets);
                    // 新任务可直接复用本地目录中的元数据。重启时等待驱动获准调度。
                    self.bind_layout(id, uri.text, directory, existing.is_none())
                        .await?;
                }
                id
            }
        };
        Ok(id)
    }

    fn file_list(meta: &Torrent, outputs: Option<&[Option<PathBuf>]>) -> Result<Value, Error> {
        // 预览默认全选。绑定后只读已提交的授权，原磁链的 so 仅在首次分配时使用。
        if outputs
            .is_some_and(|paths| paths.len() != meta.files().iter().filter(|f| !f.padding).count())
        {
            return Err(Error::InvalidStore);
        }
        let files: Vec<_> = meta
            .files()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.padding)
            .enumerate()
            .map(|(index, (id, f))| {
                let selected = outputs.is_none_or(|paths| paths[index].is_some());
                json!({"file_id":id,"path":f.path,"length":f.length,"selected":selected})
            })
            .collect();
        let mut result = json!({"info_hash":meta.identity().as_bytes(),"private":meta.is_private(),"files":files});
        if let Some(paths) = outputs {
            result["outputs"] = value(paths)?;
        }
        Ok(result)
    }

    async fn detail(
        &self,
        task: download_kernel::runtime::TaskStatus,
        display: bool,
    ) -> Result<Value, Error> {
        let id = task.id;
        let mut data = super::status::summary(task)?;
        let metrics = self.kernel.management().task_metrics(id).await?;
        if display {
            // 页面只读取完成时间和下载曲线。管理接口保留完整诊断数据。
            data["metrics"] = json!({
                "completed_at_ms": task.view.task.completed_at_ms,
                "download_history": metrics.speed_history.iter().map(|s| s.download).collect::<Vec<_>>(),
            });
        } else {
            data["connections"] = value(self.kernel.management().connections(id).await?)?;
            let mut body = Value::Object(Default::default());
            body["download"] = value(self.kernel.task_transferred(id, Direction::Download))?;
            if task.view.task.protocol != Protocol::Http {
                body["upload"] = value(self.kernel.task_transferred(id, Direction::Upload))?;
            }
            data["session_body"] = body;
            data["metrics"] = value(metrics)?;
        }
        match task.view.task.protocol {
            Protocol::Http => {
                if !display {
                    data["output"] = value(self.kernel.http_output(id).await?)?;
                }
                // written 仅用于实时展示，恢复库只会保存 next。
                let pieces = self.kernel.http_pieces(id).await?;
                data["pieces"] = Value::Array(
                    pieces
                        .into_iter()
                        .map(|p| {
                            serde_json::json!({
                                "start": p.start, "end": p.end, "next": p.next, "written": p.written
                            })
                        })
                        .collect(),
                );
            }
            Protocol::Bt if !display => {
                data["announce_after_complete"] =
                    value(self.kernel.saved_bt_announce_after_complete(id).await?)?;
            }
            Protocol::Ed2k if !display => {
                data["output"] = value(self.kernel.management().ed2k_output(id).await?)?;
            }
            Protocol::Bt | Protocol::Ed2k => {}
        }
        Ok(data)
    }
}

#[cfg(test)]
mod bt_download;
