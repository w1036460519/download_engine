//! BEP 10 的编号只在一条连接的一个方向有效。BEP 9 在 bencode 字典后紧跟原始 info 字节。
use super::{
    BLOCK,
    BtError::{self, Wire},
    Result,
    bencode::{self, Value},
    wire::frame,
};

pub(super) const BIT: u8 = 0x10;
pub(super) const LOCAL: u8 = 1;
pub(super) const PEX: u8 = 2;
pub(super) const MAX_MESSAGE: usize = 32 * 1024;
const HEADER: usize = 1024;

#[derive(Default)]
pub(super) struct Extensions {
    pub pex: Option<u8>,     // 对方指定的 ut_pex 发送编号
    pub port: Option<u16>,   // 入站连接只能转发对方声明的监听端口
    pub encrypted: bool,     // 对方声明的加密偏好，不改变本地策略
    remote: Option<u8>,      // 对端要求我们发送时使用的编号
    pub size: Option<usize>, // 一旦确认就不允许中途替换
    served: usize,           // 单连接限制重复请求造成的额外开销
}

pub(super) enum Message<'a> {
    Request(usize),
    Data(usize, usize, &'a [u8]),
    Reject(usize),
}

fn number(dict: &Value<'_>, key: &[u8]) -> Result<usize> {
    usize::try_from(dict.field(key)?.number()?).map_err(|_| Wire)
}

pub(super) fn parse(body: &[u8]) -> Result<Message<'_>> {
    let (dict, tail) = bencode::extension(body).map_err(|_| Wire)?;
    if dict.raw.len() > HEADER {
        return Err(Wire);
    }
    let index = number(&dict, b"piece").map_err(|_| Wire)?;
    match number(&dict, b"msg_type").map_err(|_| Wire)? {
        0 if tail.is_empty() => Ok(Message::Request(index)),
        1 if !tail.is_empty() && tail.len() <= BLOCK => {
            let size = number(&dict, b"total_size").map_err(|_| Wire)?;
            Ok(Message::Data(index, size, tail))
        }
        2 if tail.is_empty() => Ok(Message::Reject(index)),
        _ => Err(Wire),
    }
}

pub(super) fn hello(size: Option<usize>, pex: Option<&super::pex::Settings>) -> Vec<u8> {
    let mut body = b"\x00d1:md".to_vec();
    body.extend(format!("11:ut_metadatai{LOCAL}e").bytes());
    if pex.is_some() {
        body.extend(format!("6:ut_pexi{PEX}e").bytes());
    }
    body.push(b'e');
    if let Some(n) = size {
        body.extend(format!("13:metadata_sizei{n}e").bytes());
    }
    if let Some(port) = pex.and_then(|s| s.port) {
        body.extend(format!("1:pi{port}e").bytes());
    }
    body.push(b'e');
    frame(20, &body)
}

// BEP 10 的后续握手是增量更新。缺少的键保持原值，明确指定 0 才是停用。
fn extension_id(map: &Value<'_>, key: &[u8], previous: Option<u8>) -> Result<Option<u8>> {
    let Some(code) = map.get(key) else {
        return Ok(previous);
    };
    let id = u8::try_from(code.number().map_err(|_| Wire)?).map_err(|_| Wire)?;
    Ok((id != 0).then_some(id))
}

impl Extensions {
    pub fn update(&mut self, body: &[u8], exchange: bool) -> Result<()> {
        let (hello, tail) = bencode::extension(body).map_err(|_| Wire)?;
        if !tail.is_empty() {
            return Err(Wire);
        }
        if let Some(map) = hello.get(b"m") {
            map.dict().map_err(|_| Wire)?;
            let remote = extension_id(map, b"ut_metadata", self.remote)?;
            let pex = if exchange {
                extension_id(map, b"ut_pex", self.pex)?
            } else {
                None
            };
            // 先复核本次握手的完整映射，再一同替换。对方可在一帧中交换两个编号。
            if pex.is_some_and(|id| Some(id) == remote) {
                return Err(Wire);
            }
            self.remote = remote;
            self.pex = pex;
        }
        if exchange && let Some(port) = hello.get(b"p") {
            let p = u16::try_from(port.number().map_err(|_| Wire)?).map_err(|_| Wire)?;
            self.port = (p != 0).then_some(p);
        }
        if exchange && let Some(e) = hello.get(b"e") {
            self.encrypted = e.number().map_err(|_| Wire)? == 1;
        }
        if hello.get(b"metadata_size").is_some() {
            let size = number(&hello, b"metadata_size").map_err(|_| BtError::MetadataSize)?;
            if self.size.is_some_and(|n| n != size) {
                return Err(Wire);
            }
            if !(1..=bencode::MAX_BYTES).contains(&size) {
                return Err(BtError::MetadataSize);
            }
            self.size = Some(size);
        }
        Ok(())
    }

    pub fn id(&self) -> Result<u8> {
        self.remote.ok_or(BtError::MetadataRejected)
    }

    fn message(&self, kind: u8, index: usize, info: Option<&[u8]>) -> Result<Vec<u8>> {
        let mut data = vec![self.id()?];
        data.extend(format!("d8:msg_typei{kind}e5:piecei{index}e").bytes());
        if let Some(info) = info {
            data.extend(format!("10:total_sizei{}ee", info.len()).bytes());
            let start = index * BLOCK;
            data.extend(&info[start..info.len().min(start + BLOCK)]);
        } else {
            data.push(b'e');
        }
        Ok(frame(20, &data))
    }

    pub fn request(&self, index: usize) -> Result<Vec<u8>> {
        self.message(0, index, None)
    }

    pub fn answer(&mut self, index: usize, info: Option<&[u8]>) -> Result<Vec<u8>> {
        if let Some(raw) = info {
            let count = raw.len().div_ceil(BLOCK);
            if index < count && self.served < count * 2 {
                self.served += 1;
                return self.message(1, index, Some(raw));
            }
        }
        self.message(2, index, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_metadata_without_pex() {
        assert_eq!(&hello(None, None)[4..], b"\x14\0d1:md11:ut_metadatai1eee");
        let packet = hello(Some(100), None);
        assert_eq!(
            &packet[4..],
            b"\x14\0d1:md11:ut_metadatai1ee13:metadata_sizei100ee"
        );
        let mut ext = Extensions::default();
        ext.update(&packet[6..], false).unwrap();
        assert_eq!(ext.id(), Ok(LOCAL));
        assert_eq!(ext.size, Some(100));
        assert_eq!(ext.pex, None);
    }

    #[test]
    fn remote_number_survives_partial_handshakes_and_can_be_withdrawn() {
        let mut ext = Extensions::default();
        let first = b"d1:md12:ut_holepunchi29e11:ut_metadatai3e6:ut_pexi7eee";
        ext.update(first, true).unwrap();
        ext.update(b"d1:md6:ut_pexi8eee", true).unwrap();
        assert_eq!(ext.pex, Some(8));
        assert_eq!(ext.id(), Ok(3));
        assert_eq!(ext.update(b"d1:md6:ut_pexi3eee", true), Err(Wire));
        assert_eq!(ext.pex, Some(8));
        ext.update(b"d1:md6:ut_pexi0eee", true).unwrap();
        assert_eq!(ext.pex, None);
    }
}
