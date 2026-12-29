//! 完整任务身份。网络短地址不能用于查重或确认元数据。
use sha1::{Digest, Sha1};
use sha2::Sha256;
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum InfoHash {
    Sha1([u8; 20]),
    Sha256([u8; 32]),
}
impl InfoHash {
    pub(crate) fn stored(raw: Vec<u8>) -> rusqlite::Result<Self> {
        match raw.as_slice() {
            h if h.len() == 20 => Ok(Self::Sha1(h.try_into().unwrap())),
            h if h.len() == 32 => Ok(Self::Sha256(h.try_into().unwrap())),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Sha1(h) => h,
            Self::Sha256(h) => h,
        }
    }
    pub fn wire_hash(self) -> [u8; 20] {
        *self.as_bytes().first_chunk().unwrap()
    }
    pub(crate) fn verify(self, raw: &[u8]) -> bool {
        match self {
            Self::Sha1(h) => <[u8; 20]>::from(Sha1::digest(raw)) == h,
            Self::Sha256(h) => <[u8; 32]>::from(Sha256::digest(raw)) == h,
        }
    }
    pub fn sha1(self) -> Option<[u8; 20]> {
        if let Self::Sha1(h) = self {
            Some(h)
        } else {
            None
        }
    }
    pub fn sha256(self) -> Option<[u8; 32]> {
        if let Self::Sha256(h) = self {
            Some(h)
        } else {
            None
        }
    }
}
