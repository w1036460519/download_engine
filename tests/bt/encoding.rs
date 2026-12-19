//! 只供测试使用，按给定顺序拼接字典，不依赖内核的 BT 元数据或报文解析器。
use sha2::{Digest, Sha256};

pub(super) type Hash = [u8; 32];
pub(super) const LEAF: usize = 16384;
pub(super) const SIZE: usize = 2 * LEAF;

pub(super) fn digest(data: &[u8]) -> Hash {
    Sha256::digest(data).into()
}
pub(super) fn pair(a: Hash, b: Hash) -> Hash {
    digest(&[a, b].concat())
}
#[path = "../common/bencode.rs"]
mod bencode;
pub(super) use bencode::{bytes, dict, int};
pub(super) fn file(n: usize, root: Option<Hash>) -> Vec<u8> {
    let mut fields = vec![(b"length".as_slice(), int(n))];
    if let Some(h) = root {
        fields.push((b"pieces root", bytes(&h)));
    }
    dict(&[(b"", dict(&fields))])
}
pub(super) fn message(kind: u8, root: Hash, fields: [u32; 4], hashes: &[Hash]) -> Vec<u8> {
    let mut data = vec![kind];
    data.extend(root);
    for field in fields {
        data.extend(field.to_be_bytes());
    }
    for node in hashes {
        data.extend(node);
    }
    data
}
