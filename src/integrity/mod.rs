//! 持久化内容身份与校验证据。用于校验新下载的片和需要补写到输出文件的跨文件片。
pub(crate) mod merkle;

use crate::{Error, Protocol, TaskKey};
use serde::{Deserialize, Serialize};

// BEP 52 的叶块大小与 v1 虚拟填充的资源上限。
pub(crate) const BLOCK: usize = 16 * 1024;
pub(crate) const MAX_PADDING: u32 = 64 * 1024 * 1024;

/// 由受信任的协议校验层提供的恢复证据。协议摘要对应完整的校验单元。
/// HTTP 的表示标识不得包含凭据，续传前驱动仍需核对远端强验证器。
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum Evidence {
    Http {
        representation: String,
        strong_etag: String,
    },
    #[serde(alias = "BtV1")]
    BtSha1 {
        piece: [u8; 20],
    },
    #[serde(alias = "BtV2")]
    BtMerkle {
        root: [u8; 32],
    },
    // 管理文件按片复核。尾片的实际字节数无法单独确定其在文件树中的高度。
    #[serde(alias = "BtV2Piece")]
    BtMerklePiece {
        root: [u8; 32], // 已验证片层中的目标摘要
        height: u32,    // 片根距 16 KiB 叶块的层数
    },
    BtHybrid {
        piece: [u8; 20],
        root: [u8; 32],
    },
    // 同一个断点原子保存两套证据。区间不含 v1 虚拟填充。
    BtHybridPiece {
        piece: [u8; 20], // v1 含填充的整片 SHA-1
        root: [u8; 32],  // v2 真实文件的片根
        height: u32,     // v2 片根距叶层高度
        padding: u32,    // 仅追加给 v1 的零字节数
    },
    Ed2k {
        part: [u8; 16],
    },
}

impl Evidence {
    pub(crate) fn compatible(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
            && (!matches!(self, Self::Http { .. }) || self == other)
    }

    pub(crate) fn protocol(&self) -> Result<Protocol, Error> {
        match self {
            Evidence::Http {
                representation,
                strong_etag,
            } => {
                let tag = strong_etag.as_bytes();
                if representation.is_empty()
                    || tag.len() < 2
                    || tag[0] != b'"'
                    || tag[tag.len() - 1] != b'"'
                    || tag[1..tag.len() - 1]
                        .iter()
                        .any(|&c| c <= 32 || c == b'"' || c == 127)
                {
                    return Err(Error::InvalidInput);
                }
                Ok(Protocol::Http)
            }
            Evidence::BtSha1 { .. }
            | Evidence::BtMerkle { .. }
            | Evidence::BtMerklePiece { .. }
            | Evidence::BtHybridPiece { .. }
            | Evidence::BtHybrid { .. } => Ok(Protocol::Bt),
            Evidence::Ed2k { .. } => Ok(Protocol::Ed2k),
        }
    }
}

pub(crate) fn magnet_key(key: &TaskKey) -> bool {
    key.protocol == Protocol::Bt
        && key
            .fingerprint
            .strip_prefix("magnet:")
            .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

// 按任务指纹指定断点必须具备的证据，恢复时不能由断点自行声明可降级的版本。
#[derive(Clone, Copy)]
pub(crate) enum ProofKind {
    Sha1,
    Merkle,
    Hybrid,
}

impl ProofKind {
    pub(crate) const SHA1_KEY: &'static str = "bt1";
    pub(crate) const MERKLE_KEY: &'static str = "bt2";
    pub(crate) const HYBRID_KEY: &'static str = "bt-hybrid";

    pub(crate) fn required(key: &TaskKey) -> Option<Self> {
        if key.protocol != Protocol::Bt {
            return None;
        }
        Self::parse(&key.fingerprint)
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        let (version, digest) = value.split_once(':')?;
        if digest.len() != 64 || !digest.bytes().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        match version {
            Self::SHA1_KEY => Some(Self::Sha1),
            Self::MERKLE_KEY => Some(Self::Merkle),
            Self::HYBRID_KEY => Some(Self::Hybrid),
            _ => None,
        }
    }

    pub(crate) fn accepts(self, proof: &Evidence) -> bool {
        matches!(
            (self, proof),
            (Self::Sha1, Evidence::BtSha1 { .. })
                | (Self::Merkle, Evidence::BtMerklePiece { .. })
                | (Self::Hybrid, Evidence::BtHybridPiece { .. })
        )
    }
}
