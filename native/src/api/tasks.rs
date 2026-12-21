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
        let Add { source, paused } = decode(body)?;
        self.attach(source, None, paused).await
    }

    pub(super) async fn restore(&self, body: &[u8]) -> Result<Value, Error> {
        let Restore { task_id, source } = decode(body)?;
        self.attach(source, Some(task_id), false).await
    }

    async fn attach(
        &self,
        source: Source,
        existing: Option<TaskId>,
        paused: bool,
    ) -> Result<Value, Error> {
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
                    None => self.kernel.add_bt(source, cfg, paused).await,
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
        }
        let r: Request = decode(body)?;
        let meta = match (r.task_id, r.torrent_path) {
            (Some(id), None) => Torrent::parse(&self.metadata(id).await?.1).map_err(bt_error)?,
            (None, Some(path)) => sources::torrent(path).await?,
            _ => return Err(Error::InvalidInput),
        };
        let selection = r
            .uri
            .map(|uri| Magnet::parse(&uri)?.selection(&meta))
            .transpose()
            .map_err(bt_error)?;
        let files: Vec<_> = meta
            .files()
            .iter()
            .enumerate()
            .filter(|(_, f)| !f.padding)
            .map(|(id, f)| {
                json!({"file_id":id,"path":f.path,"length":f.length,
                "selected": selection.as_ref().is_none_or(|s| s[id])})
            })
            .collect();
        Ok(
            json!({"v1":meta.info_hash_v1().is_some(),"v2":meta.info_hash_v2().is_some(),"private":meta.is_private(),"files":files}),
        )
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
    use std::io::{Read, Write};
    let directory = path.parent().ok_or(Error::InvalidInput)?;
    let mut tmp = tempfile::NamedTempFile::new_in(directory).map_err(|_| Error::Storage)?;
    tmp.write_all(bytes)
        .and_then(|_| tmp.as_file().sync_all())
        .map_err(|_| Error::Storage)?;
    match tmp.persist_noclobber(&path) {
        Ok(_) => Ok(()),
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists && path.is_file() => {
            let mut existing = Vec::new();
            std::fs::File::open(&path)
                .and_then(|f| f.take(bytes.len() as u64 + 1).read_to_end(&mut existing))
                .map_err(|_| Error::Storage)?;
            if existing == bytes {
                Ok(())
            } else {
                Err(Error::Conflict)
            }
        }
        Err(_) => Err(Error::Storage),
    }
}
