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
    let mut body = format!("\x00d1:md11:ut_metadatai{LOCAL}e").into_bytes();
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

impl Extensions {
    pub fn update(&mut self, body: &[u8], exchange: bool) -> Result<()> {
        let (hello, tail) = bencode::extension(body).map_err(|_| Wire)?;
        if !tail.is_empty() {
            return Err(Wire);
        }
        if let Some(map) = hello.get(b"m") {
            map.dict().map_err(|_| Wire)?;
            if let Some(code) = map.get(b"ut_metadata") {
                let id = u8::try_from(code.number().map_err(|_| Wire)?).map_err(|_| Wire)?;
                self.remote = (id != 0).then_some(id);
            }
            if exchange && let Some(code) = map.get(b"ut_pex") {
                let id = u8::try_from(code.number().map_err(|_| Wire)?).map_err(|_| Wire)?;
                self.pex = (id != 0).then_some(id);
            }
            if exchange && self.pex.is_some() && self.pex == self.remote {
                return Err(Wire);
            }
        }
        if exchange && let Some(port) = hello.get(b"p") {
            let p = u16::try_from(port.number().map_err(|_| Wire)?).map_err(|_| Wire)?;
            self.port = (p != 0).then_some(p);
        }
        if exchange && let Some(e) = hello.get(b"e") {
            self.encrypted = e.number().map_err(|_| Wire)? == 1;
        }
        if hello.get(b"metadata_size").is_some() {
            let size = number(&hello, b"metadata_size").map_err(|_| Wire)?;
            if !(1..=bencode::MAX_BYTES).contains(&size) || self.size.is_some_and(|n| n != size) {
                return Err(Wire);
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
