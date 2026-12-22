//! 添加前的短期上下文。只有地址进入恢复记录，解析结果仅用于本次判重和注册。
use super::{Error, Link, Magnet, Service, Source, TaskId, bt_error, http_error, value};
use download_kernel::{
    Management,
    link::{self, Parsed},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Serialize)]
#[serde(transparent)]
pub(super) struct Address<T> {
    pub(super) text: String,
    #[serde(skip)]
    pub(super) parsed: Box<T>,
}

pub(super) type TaskContext = Source<Address<Link>, Address<Magnet>>;

impl TaskContext {
    pub(super) fn from_link(raw: &str, root: PathBuf) -> Result<Self, Error> {
        if !root.is_absolute() {
            return Err(Error::InvalidInput);
        }
        let (link, protocol) = link::parse_context(raw)?;
        let text = link.address;
        Ok(match protocol {
            Parsed::Http => Self::Http {
                url: text,
                output: root.join(link.name),
            },
            Parsed::Ed2k(parsed) => Self::Ed2k {
                link: Address { text, parsed },
                output: root.join(link.name),
            },
            Parsed::Bt(parsed) => Self::PublicMagnet {
                uri: Address { text, parsed },
                directory: root,
            },
        })
    }

    /// 指定了输出路径的调用和重启恢复共用协议解析，绝不再次计算文件名。
    pub(super) fn from_source(source: Source) -> Result<Self, Error> {
        match source {
            Source::Http { url, output } => {
                let (link, Parsed::Http) = link::parse_context(&url)? else {
                    return Err(Error::InvalidInput);
                };
                Ok(Self::Http {
                    url: link.address,
                    output,
                })
            }
            Source::Ed2k { link, output } => {
                let (link, Parsed::Ed2k(parsed)) = link::parse_context(&link)? else {
                    return Err(Error::InvalidInput);
                };
                Ok(Self::Ed2k {
                    link: Address {
                        text: link.address,
                        parsed,
                    },
                    output,
                })
            }
            Source::PublicMagnet { uri, directory } => {
                let (link, Parsed::Bt(parsed)) = link::parse_context(&uri)? else {
                    return Err(Error::InvalidInput);
                };
                Ok(Self::PublicMagnet {
                    uri: Address {
                        text: link.address,
                        parsed,
                    },
                    directory,
                })
            }
            Source::ImportedTorrent(request) => Ok(Self::ImportedTorrent(request)),
        }
    }

    /// 复用各协议自己的身份与目标路径规则。未命中之前不领取预览、不分配文件、不启动驱动。
    pub(super) async fn find(&self, m: &Management) -> Result<Option<TaskId>, Error> {
        match self {
            Self::Http { url, output } => {
                m.find_http(url, output.clone()).await.map_err(http_error)
            }
            Self::Ed2k { link, output } => m.find_ed2k(&link.parsed, output.clone()).await,
            Self::PublicMagnet { uri, directory } => m
                .find_magnet(&uri.parsed, directory)
                .await
                .map_err(bt_error),
            Self::ImportedTorrent(r) => m.find_import(r.request.clone()).await,
        }
    }

    pub(super) fn kind(&self) -> Kind {
        match self {
            Self::Http { .. } => Kind::Http,
            Self::Ed2k { .. } => Kind::Ed2k,
            Self::PublicMagnet { .. } => Kind::Magnet,
            Self::ImportedTorrent(_) => Kind::Torrent,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Http,
    Ed2k,
    Magnet,
    Torrent,
}

impl Service {
    pub(super) async fn added(&self, kind: Kind, id: TaskId) -> Result<Value, Error> {
        let m = self.kernel.management();
        match kind {
            Kind::Http => Ok(json!({"task_id":id,"output":self.kernel.http_output(id).await?})),
            Kind::Ed2k => Ok(json!({"task_id":id,"output":m.ed2k_output(id).await?})),
            Kind::Magnet => Ok(json!({"task_id":id})),
            Kind::Torrent => value(m.bt_outputs(id).await?),
        }
    }
}
