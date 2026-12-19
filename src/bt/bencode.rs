//! 有界的零拷贝 bencode 解码。保留每个值的原始编码，计算信息哈希时不重新序列化。
use super::{BtError::Metainfo, Result};

const MAX_DEPTH: usize = 48;
const MAX_VALUES: usize = 262_144;
pub(super) const MAX_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct Value<'a> {
    pub raw: &'a [u8],
    kind: Kind<'a>,
}

enum Kind<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    Dict(Vec<(&'a [u8], Value<'a>)>),
}

impl<'a> Value<'a> {
    pub fn bytes(&self) -> Result<&'a [u8]> {
        match self.kind {
            Kind::Bytes(s) => Ok(s),
            _ => Err(Metainfo),
        }
    }
    pub fn number(&self) -> Result<u64> {
        match self.kind {
            Kind::Int(n) => n.try_into().map_err(|_| Metainfo),
            _ => Err(Metainfo),
        }
    }
    pub fn list(&self) -> Result<&[Value<'a>]> {
        match &self.kind {
            Kind::List(l) => Ok(l),
            _ => Err(Metainfo),
        }
    }
    pub fn dict(&self) -> Result<&[(&'a [u8], Value<'a>)]> {
        match &self.kind {
            Kind::Dict(entries) => Ok(entries),
            _ => Err(Metainfo),
        }
    }
    pub fn get(&self, key: &[u8]) -> Option<&Value<'a>> {
        let Kind::Dict(d) = &self.kind else {
            return None;
        };
        d.binary_search_by(|(k, _)| k.cmp(&key))
            .ok()
            .map(|i| &d[i].1)
    }
    pub fn field(&self, key: &[u8]) -> Result<&Value<'a>> {
        self.get(key).ok_or(Metainfo)
    }
}

struct Decoder<'a> {
    rest: &'a [u8],
    budget: usize,
    canonical: bool, // 原始种子必须有序，扩展消息允许乱序字典但禁止重复键
}

impl<'a> Decoder<'a> {
    fn peek(&self) -> Result<u8> {
        self.rest.first().copied().ok_or(Metainfo)
    }

    fn digits(&mut self, end: u8) -> Result<&'a str> {
        let n = self
            .rest
            .iter()
            .take(21)
            .position(|&b| b == end)
            .ok_or(Metainfo)?;
        let value = &self.rest[..n];
        if n == 0 || n > 1 && value[0] == b'0' || !value.iter().all(u8::is_ascii_digit) {
            return Err(Metainfo);
        }
        self.rest = &self.rest[n + 1..];
        std::str::from_utf8(value).map_err(|_| Metainfo)
    }

    fn string(&mut self) -> Result<&'a [u8]> {
        let n = self.digits(b':')?.parse::<usize>().map_err(|_| Metainfo)?;
        let (s, tail) = self.rest.split_at_checked(n).ok_or(Metainfo)?;
        self.rest = tail;
        Ok(s)
    }

    fn value(&mut self, depth: usize) -> Result<Value<'a>> {
        if depth > MAX_DEPTH || self.budget == 0 {
            return Err(Metainfo);
        }
        self.budget -= 1;
        let start = self.rest;
        let kind = match self.peek()? {
            b'i' => {
                self.rest = &self.rest[1..];
                let negative = self.peek()? == b'-';
                if negative {
                    self.rest = &self.rest[1..];
                }
                let digits = self.digits(b'e')?;
                if negative && digits == "0" {
                    return Err(Metainfo);
                }
                let n = std::str::from_utf8(&start[1..start.len() - self.rest.len() - 1])
                    .map_err(|_| Metainfo)?
                    .parse()
                    .map_err(|_| Metainfo)?;
                Kind::Int(n)
            }
            b'0'..=b'9' => Kind::Bytes(self.string()?),
            b'l' => {
                self.rest = &self.rest[1..];
                let mut list = Vec::new();
                while self.peek()? != b'e' {
                    list.push(self.value(depth + 1)?);
                }
                self.rest = &self.rest[1..];
                Kind::List(list)
            }
            b'd' => {
                self.rest = &self.rest[1..];
                let mut dict = Vec::new();
                while self.peek()? != b'e' {
                    let k = self.string()?;
                    if self.canonical && dict.last().is_some_and(|(prev, _)| *prev >= k) {
                        return Err(Metainfo);
                    }
                    dict.push((k, self.value(depth + 1)?));
                }
                self.rest = &self.rest[1..];
                if !self.canonical {
                    dict.sort_unstable_by_key(|entry| entry.0);
                    if dict.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                        return Err(Metainfo);
                    }
                }
                Kind::Dict(dict)
            }
            _ => return Err(Metainfo),
        };
        Ok(Value {
            raw: &start[..start.len() - self.rest.len()],
            kind,
        })
    }
}

pub(super) fn decode(data: &[u8]) -> Result<Value<'_>> {
    if data.len() > MAX_BYTES {
        return Err(Metainfo);
    }
    let mut decoder = Decoder {
        rest: data,
        budget: MAX_VALUES,
        canonical: true,
    };
    let result = decoder.value(0)?;
    if !decoder.rest.is_empty() {
        return Err(Metainfo);
    }
    Ok(result)
}

// BEP 9 的数据紧接字典之后，禁止按分隔符扫描二进制正文。
pub(super) fn extension(data: &[u8]) -> Result<(Value<'_>, &[u8])> {
    dictionary_prefix(data, 1024)
}

pub(super) fn dictionary_prefix(data: &[u8], budget: usize) -> Result<(Value<'_>, &[u8])> {
    let mut decoder = Decoder {
        rest: data,
        budget,
        canonical: false,
    };
    let value = decoder.value(0)?;
    value.dict()?;
    Ok((value, decoder.rest))
}
