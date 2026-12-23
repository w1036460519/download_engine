//! 数据库共享原始 info 和必要的片层。外层 Tracker 只与导入它的任务关联。
use super::{Magnet, Torrent, bencode, tracker};
use crate::Error;
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Hashes {
    pub v1: Option<[u8; 20]>,
    pub v2: Option<[u8; 32]>,
}

impl From<&Magnet> for Hashes {
    fn from(value: &Magnet) -> Self {
        Self {
            v1: value.info_hash_v1(),
            v2: value.info_hash_v2(),
        }
    }
}

pub(crate) struct Exchange {
    pub hashes: Hashes,
    pub bytes: Arc<[u8]>,
}

pub(crate) struct Import {
    pub exchange: Exchange,
    pub preview: Option<Preview>,
}

/// 仅从预览确认添加时需要原件指纹和请求编号，直接绑定只存最小种子。
pub(crate) struct Preview {
    pub fingerprint: String,
    pub request: String,
    pub trackers: Vec<u8>,
}

impl Torrent {
    /// 一次解码同时生成预览、整份文件的摘要和最小交换内容。未确认的预览不写入任务库。
    pub fn preview(bytes: &[u8]) -> super::Result<Self> {
        Self::parse_input(bytes, true)
    }

    pub(super) fn parse_input(bytes: &[u8], preview: bool) -> super::Result<Self> {
        let root = bencode::decode(bytes)?;
        let mut torrent = Self::from_root(&root)?;
        let mut raw = b"d4:info".to_vec();
        raw.extend_from_slice(&torrent.info);
        if let Some(layers) = root.get(b"piece layers") {
            raw.extend_from_slice(b"12:piece layers");
            raw.extend_from_slice(layers.raw);
        }
        raw.push(b'e');
        let preview = if preview {
            let tiers: Vec<Vec<_>> = torrent
                .trackers
                .iter()
                .map(|tier| tier.iter().map(url::Url::as_str).collect())
                .collect();
            Some(Preview {
                fingerprint: hex::encode(Sha256::digest(bytes)),
                request: String::new(),
                trackers: serde_json::to_vec(&(torrent.tiered, tiers))
                    .map_err(|_| Error::InvalidInput)?,
            })
        } else {
            None
        };
        torrent.import = Some(Box::new(Import {
            exchange: Exchange {
                hashes: torrent.catalog_hashes(),
                bytes: raw.into(),
            },
            preview,
        }));
        Ok(torrent)
    }

    pub(crate) fn into_import(self) -> Result<Box<Import>, Error> {
        self.import.ok_or(Error::InvalidInput)
    }

    pub fn preview_fingerprint(&self) -> Option<&str> {
        Some(&self.import.as_ref()?.preview.as_ref()?.fingerprint)
    }

    /// 请求摘要包含原件路径摘要、原件内容摘要和规范保存父目录，不含已分配的重名编号。
    pub fn confirm_preview(&mut self, request: String) -> Result<(), Error> {
        if !valid_digest(&request) {
            return Err(Error::InvalidInput);
        }
        self.import
            .as_mut()
            .and_then(|m| m.preview.as_mut())
            .ok_or(Error::InvalidInput)?
            .request = request;
        Ok(())
    }

    pub(crate) fn catalog_hashes(&self) -> Hashes {
        Hashes {
            v1: self.info_hash_v1(),
            v2: self.info_hash_v2(),
        }
    }

    pub(crate) fn from_catalog(exchange: Exchange, trackers: &[u8]) -> Result<Self, Error> {
        let mut torrent = Self::decode_stored(&exchange.bytes).map_err(|_| Error::InvalidStore)?;
        if torrent.catalog_hashes() != exchange.hashes || !torrent.trackers.is_empty() {
            return Err(Error::InvalidStore);
        }
        let (tiered, tiers): (bool, Vec<Vec<String>>) =
            serde_json::from_slice(trackers).map_err(|_| Error::InvalidStore)?;
        if tiers.iter().map(Vec::len).sum::<usize>() > tracker::MAX_TRACKERS {
            return Err(Error::InvalidStore);
        }
        torrent.tiered = tiered;
        torrent.trackers = tiers
            .into_iter()
            .map(|tier| {
                tier.into_iter()
                    .map(|url| {
                        tracker::parse_url(&url)
                            .filter(tracker::valid)
                            .ok_or(Error::InvalidStore)
                    })
                    .collect::<Result<_, _>>()
            })
            .collect::<Result<_, _>>()?;
        Ok(torrent)
    }
}

pub(crate) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}
