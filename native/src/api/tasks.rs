use super::{Service, decode, value};
use crate::sources::{self, DISK};
use download_kernel::{
    Error, Protocol, TaskId,
    bt::{BtError, Magnet, Torrent},
    ed2k::{Ed2kError, Link},
    http::HttpError,
    runtime::{BtSource, BtState, BtTask, Ed2kState, HttpState},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Source {
    Http {
        url: String,
        output: Option<PathBuf>,
    },
    Ed2k {
        link: String,
        output: PathBuf,
    },
    Torrent {
        torrent_path: PathBuf,
        outputs: Vec<Option<PathBuf>>,
    },
    PublicMagnet {
        uri: String,
        directory: PathBuf,
    },
    BoundMagnet {
        uri: String,
        directory: PathBuf,
        torrent_path: PathBuf,
        outputs: Vec<Option<PathBuf>>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    source: Source,
    #[serde(default)]
    paused: bool,
    announce_after_complete: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Restore {
    task_id: TaskId,
    source: Source,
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
    pub(super) async fn add(&self, body: &[u8]) -> Result<Value, Error> {
        let Add {
            source,
            paused,
            announce_after_complete,
        } = decode(body)?;
        self.attach(source, None, paused, announce_after_complete)
            .await
    }

    pub(super) async fn restore(&self, body: &[u8]) -> Result<Value, Error> {
        let Restore { task_id, source } = decode(body)?;
        self.attach(source, Some(task_id), false, None).await
    }

    async fn attach(
        &self,
        source: Source,
        existing: Option<TaskId>,
        paused: bool,
        announce_after_complete: Option<bool>,
    ) -> Result<Value, Error> {
        if announce_after_complete.is_some()
            && matches!(source, Source::Http { .. } | Source::Ed2k { .. })
        {
            return Err(Error::InvalidInput);
        }
        let id = match source {
            Source::Http { url, output } => {
                let t = match (existing, output) {
                    (Some(id), None) => self.kernel.restore_http(id, &url, DISK).await,
                    (None, Some(path)) => self.kernel.add_http(&url, path, DISK, paused).await,
                    _ => return Err(Error::InvalidInput),
                }
                .map_err(http_error)?;
                return Ok(
                    json!({"task_id":t.id(),"output":self.kernel.http_output(t.id()).await?}),
                );
            }
            Source::Ed2k { link, output } => {
                let cfg = self.sources.ed2k.clone().ok_or(Error::Unsupported)?;
                let link = Link::parse(&link).map_err(|_| Error::InvalidInput)?;
                let t = match existing {
                    Some(id) => self.kernel.restore_ed2k(id, link, output, cfg).await,
                    None => self.kernel.add_ed2k(link, output, cfg, paused).await,
                }
                .map_err(|error| match error {
                    Ed2kError::Kernel(e) => e,
                    _ => Error::InvalidInput,
                })?;
                t.id()
            }
            source => {
                let source = match source {
                    Source::Torrent {
                        torrent_path,
                        outputs,
                    } => {
                        let torrent = sources::torrent(torrent_path).await?;
                        let entries = sources::entries(&torrent, outputs)?;
                        BtSource::Torrent { torrent, entries }
                    }
                    Source::PublicMagnet { uri, directory } => BtSource::PublicMagnet {
                        magnet: Magnet::parse(&uri).map_err(bt_error)?,
                        directory,
                    },
                    Source::BoundMagnet {
                        uri,
                        directory,
                        torrent_path,
                        outputs,
                    } if existing.is_some() => {
                        let torrent = Box::new(sources::torrent(torrent_path).await?);
                        BtSource::BoundMagnet {
                            magnet: Magnet::parse(&uri).map_err(bt_error)?,
                            directory,
                            entries: sources::entries(&torrent, outputs)?,
                            torrent,
                        }
                    }
                    _ => return Err(Error::InvalidInput),
                };
                let cfg = match &source {
                    BtSource::Torrent { torrent, .. } if torrent.is_private() => {
                        &self.sources.private
                    }
                    _ => &self.sources.public,
                }
                .clone()
                .ok_or(Error::Unsupported)?;
                let pending = matches!(source, BtSource::PublicMagnet { .. });
                let t = match existing {
                    Some(id) => self.kernel.restore_bt(id, source, cfg).await,
                    None => {
                        self.kernel
                            .add_bt_with_announce(
                                source,
                                cfg,
                                paused,
                                announce_after_complete.unwrap_or(true),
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
                }
                id
            }
        };
        Ok(json!({"task_id":id}))
    }

    async fn metadata(&self, id: TaskId) -> Result<(BtTask, Arc<[u8]>), Error> {
        if self.kernel.bt_state(id).await? != BtState::AwaitingLayout {
            return Err(Error::Conflict);
        }
        let t = self
            .magnets
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or(Error::Missing)?;
        let meta = t.metainfo().ok_or(Error::Busy)?;
        Ok((t, meta))
    }

    pub(super) async fn files(&self, body: &[u8]) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            task_id: Option<TaskId>,
            torrent_path: Option<PathBuf>,
            uri: Option<String>,
            directory: Option<PathBuf>,
        }
        let r: Request = decode(body)?;
        let magnet = r
            .uri
            .as_deref()
            .map(Magnet::parse)
            .transpose()
            .map_err(bt_error)?;
        let mut outputs = None;
        let meta = match (r.task_id, r.torrent_path, r.directory) {
            (Some(id), None, None) => {
                Torrent::parse(&self.metadata(id).await?.1).map_err(bt_error)?
            }
            (None, Some(path), None) => sources::torrent(path).await?,
            (Some(id), Some(path), Some(directory)) => {
                let source = magnet.as_ref().ok_or(Error::InvalidInput)?;
                let meta = sources::torrent(path).await?;
                outputs = Some(
                    self.kernel
                        .bound_magnet_outputs(id, source, &directory, &meta)
                        .await
                        .map_err(bt_error)?,
                );
                meta
            }
            _ => return Err(Error::InvalidInput),
        };
        // 已绑定时以实际授权为准，原磁链的 so 仅用于首次选择。
        let selection = if outputs.is_none() {
            magnet
                .map(|m| m.selection(&meta))
                .transpose()
                .map_err(bt_error)?
        } else {
            None
        };
        let files: Vec<_> = meta
            .files()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.padding)
            .enumerate()
            .map(|(index, (id, f))| {
                let selected = match &outputs {
                    Some(paths) => paths[index].is_some(),
                    None => selection.as_ref().is_none_or(|s| s[id]),
                };
                json!({"file_id":id,"path":f.path,"length":f.length,"selected":selected})
            })
            .collect();
        let mut result = json!({"v1":meta.info_hash_v1().is_some(),"v2":meta.info_hash_v2().is_some(),"private":meta.is_private(),"files":files});
        if let Some(paths) = outputs {
            result["outputs"] = value(paths)?;
        }
        Ok(result)
    }

    pub(super) async fn bind(&self, body: &[u8]) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            task_id: TaskId,
            outputs: Vec<Option<PathBuf>>,
            torrent_path: PathBuf,
        }
        let r: Request = decode(body)?;
        let (t, bytes) = self.metadata(r.task_id).await?;
        let meta = Torrent::parse(&bytes).map_err(bt_error)?;
        let entries = sources::entries(&meta, r.outputs)?;
        // 宿主明确给出归档目标。只建立新文件，重试时只接受完全一致的元数据。
        let path = r.torrent_path;
        if !path.is_absolute() {
            return Err(Error::InvalidInput);
        }
        tokio::task::spawn_blocking(move || archive(path, &bytes))
            .await
            .map_err(|_| Error::Closed)??;
        t.bind_files(entries).await.map_err(bt_error)?;
        self.magnets.lock().await.remove(&r.task_id);
        Ok(Value::Null)
    }

    pub(super) async fn detail(&self, id: TaskId) -> Result<Value, Error> {
        let m = self.kernel.management();
        let view = m.snapshot(id).await?;
        let mut data = json!({"task_id":id,"view":value(view)?,"connections":value(m.connections(id).await?)?});
        if view.task.protocol == Protocol::Bt {
            data["announce_after_complete"] = value(self.kernel.bt_announce_after_complete(id))?;
        }
        let state = match view.task.protocol {
            Protocol::Http => {
                data["output"] = value(self.kernel.http_output(id).await?)?;
                match self.kernel.http_state(id).await? {
                    HttpState::Waiting { .. } => "Waiting".into(),
                    HttpState::Failed(_) => "Failed".into(),
                    other => format!("{other:?}"),
                }
            }
            Protocol::Bt => match self.kernel.bt_state(id).await? {
                BtState::Failed(_) => "Failed".into(),
                other => format!("{other:?}"),
            },
            Protocol::Ed2k => match self.kernel.ed2k_state(id).await? {
                Ed2kState::Failed(_) => "Failed".into(),
                other => format!("{other:?}"),
            },
        };
        data["state"] = Value::String(state);
        Ok(data)
    }
}

fn archive(path: PathBuf, bytes: &[u8]) -> Result<(), Error> {
    use download_kernel::storage::StorageResult;
    use std::io::{Read, Write};
    let directory = path.parent().ok_or(Error::InvalidInput)?;
    let mut tmp = tempfile::NamedTempFile::new_in(directory).storage("create_archive", &path)?;
    tmp.write_all(bytes)
        .storage_at("write_archive", &path, 0, bytes.len() as u64)?;
    tmp.as_file().sync_all().storage("sync_archive", &path)?;
    match tmp.persist_noclobber(&path) {
        Ok(_) => Ok(()),
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if !path
                .metadata()
                .storage("archive_metadata", &path)?
                .is_file()
            {
                return Err(Error::Conflict);
            }
            let mut existing = Vec::new();
            std::fs::File::open(&path)
                .and_then(|f| f.take(bytes.len() as u64 + 1).read_to_end(&mut existing))
                .storage("read_archive", &path)?;
            if existing == bytes {
                Ok(())
            } else {
                Err(Error::Conflict)
            }
        }
        Err(e) => Err(e.error).storage("publish_archive", &path),
    }
}

#[cfg(test)]
mod bt_download;
