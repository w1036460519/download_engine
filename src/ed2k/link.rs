//! 只接受文件链接。展示名称和来源提示均不授予写盘或拨号权限。
use super::{
    Ed2kError::{HashSet, Link as Invalid},
    Hash, PART_SIZE, Result,
};
use md4::{Digest, Md4};
use std::{net::SocketAddr, ops::Range};

const MAX_FILE: u64 = 1 << 38;
pub(crate) const MAX_SOURCES: usize = 256;

#[derive(Clone, Copy)]
pub(super) struct File {
    pub size: u64,
    pub hash: Hash,
}
impl File {
    pub fn parts(self) -> usize {
        self.size.div_ceil(PART_SIZE) as usize
    }
    // 状态图和哈希集使用协议片数，恰好整除时多出的空片永远不分配请求。
    pub fn status_count(self) -> usize {
        (self.size / PART_SIZE + 1) as usize
    }
    pub fn count(self) -> usize {
        if self.size < PART_SIZE {
            0
        } else {
            self.status_count()
        }
    }
    pub fn span(self, index: usize) -> Range<u64> {
        let start = index as u64 * PART_SIZE;
        start..self.size.min(start + PART_SIZE)
    }
    pub fn validate(self, raw: &[u8]) -> Result<Vec<Hash>> {
        let (parts, tail) = raw.as_chunks::<16>();
        if self.count() == 0
            || !tail.is_empty()
            || parts.len() != self.count()
            || self.size.is_multiple_of(PART_SIZE)
                && parts.last() != Some(&Hash::from(Md4::digest([])))
            || Hash::from(Md4::digest(raw)) != self.hash
        {
            return Err(HashSet);
        }
        Ok(parts.to_vec())
    }
}

/// 离线解析结果。仅文件大小和文件哈希参与内容标识，来源和 AICH 提示由上层决定是否采用。
pub struct Link {
    // 任务的来源身份独立于协议文件哈希，保留文件名及来源参数的差异。
    pub(super) source_digest: [u8; 32],
    pub(super) file: File,
    pub(super) name: String,
    pub(super) parts: Option<Vec<Hash>>,
    pub(super) sources: Vec<SocketAddr>,
    aich: Option<[u8; 20]>,
}
fn hash(s: &str) -> Result<Hash> {
    let mut h = [0; 16];
    hex::decode_to_slice(s, &mut h).map_err(|_| Invalid)?;
    Ok(h)
}

fn aich(s: &str) -> Result<[u8; 20]> {
    if s.len() != 32 {
        return Err(Invalid);
    }
    let mut out = [0; 20];
    let mut bits = 0;
    let mut word = 0u16;
    let mut i = 0;
    for b in s.bytes().map(|b| b.to_ascii_uppercase()) {
        let n = match b {
            b'A'..=b'Z' => b - b'A',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return Err(Invalid),
        };
        word = word << 5 | u16::from(n);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out[i] = (word >> bits) as u8;
            i += 1;
        }
    }
    Ok(out)
}
fn filename(s: &str) -> Result<String> {
    // 只把字段本身解码一次。'+' 在文件名中就是加号，字段内空白不能从任务身份中丢失。
    let name = crate::link::text_component(s).ok_or(Invalid)?;
    if matches!(name.trim(), "" | "." | "..")
        || name.len() > 255
        || name.contains(['/', '\\', ':', '|'])
    {
        return Err(Invalid);
    }
    Ok(name.into_owned())
}

impl Link {
    /// 从完整 ed2k 文件链接读取哈希、文件名和可选 p、h、sources 字段。拒绝错误的哈希集和重复字段。
    /// 最长 2 MiB，支持至 256 GiB 的文件。仅接受明确的 IP 端点，不自动解析或连接。
    pub fn parse(input: &str) -> Result<Self> {
        Self::parse_normalized(input).map(|(link, _)| link)
    }

    pub(crate) fn parse_normalized(input: &str) -> Result<(Self, String)> {
        if input.len() > 2 * 1024 * 1024 {
            return Err(Invalid);
        }
        let input = input.trim();
        let mut fields = input.split('|');
        if !fields
            .next()
            .is_some_and(|v| v.eq_ignore_ascii_case("ed2k://"))
            || !fields
                .next()
                .is_some_and(|v| v.eq_ignore_ascii_case("file"))
        {
            return Err(Invalid);
        }
        let name = filename(fields.next().ok_or(Invalid)?)?;
        let n = fields.next().ok_or(Invalid)?;
        if !n.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Invalid);
        }
        let size = n.parse().map_err(|_| Invalid)?;
        let file = File {
            size,
            hash: hash(fields.next().ok_or(Invalid)?)?,
        };
        if size > MAX_FILE || (size == 0 && file.hash != Hash::from(Md4::digest([]))) {
            return Err(Invalid);
        }
        let address = Self::address(input, &name)?;
        let mut link = Self {
            source_digest: sha2::Sha256::digest(address.as_bytes()).into(),
            file,
            name,
            parts: None,
            aich: None,
            sources: Vec::new(),
        };
        loop {
            let field = fields.next().ok_or(Invalid)?;
            if field == "/" {
                break;
            }
            if let Some(p) = field.strip_prefix("p=")
                && link.parts.is_none()
            {
                let mut raw = Vec::new();
                for item in p.split(':') {
                    if raw.len() / 16 >= file.count() {
                        return Err(HashSet);
                    }
                    raw.extend(hash(item).map_err(|_| HashSet)?);
                }
                link.parts = Some(file.validate(&raw)?);
            } else if let Some(h) = field.strip_prefix("h=")
                && link.aich.is_none()
            {
                link.aich = Some(aich(h)?);
            } else {
                return Err(Invalid);
            }
        }
        if let Some(field) = fields.next() {
            let sources = field.strip_prefix("sources,").ok_or(Invalid)?;
            for (i, addr) in sources.split(',').enumerate() {
                if i >= MAX_SOURCES {
                    return Err(Invalid);
                }
                let addr = addr.parse::<SocketAddr>().map_err(|_| Invalid)?;
                if addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast() {
                    return Err(Invalid);
                }
                if !link.sources.contains(&addr) {
                    link.sources.push(addr);
                }
            }
            if fields.next() != Some("/") || fields.next().is_some() {
                return Err(Invalid);
            }
        }
        Ok((link, address))
    }
    fn address(raw: &str, name: &str) -> Result<String> {
        let fields = raw.trim().splitn(4, '|').nth(3).ok_or(Invalid)?;
        let name = name.replace('%', "%25");
        Ok(format!("ed2k://|file|{name}|{fields}"))
    }
    /// 返回经过路径检查的展示名，不作为默认保存路径。
    pub fn name(&self) -> &str {
        &self.name
    }
    /// 返回文件的有效正文总字节数。
    pub fn size(&self) -> u64 {
        self.file.size
    }
    /// 返回 ED2K 文件标识，与原始链接中大小写无关。
    pub fn file_hash(&self) -> [u8; 16] {
        self.file.hash
    }
    /// 返回已验证的链接哈希集。整片倍数时末项是空片摘要。
    pub fn part_hashes(&self) -> Option<&[[u8; 16]]> {
        self.parts.as_deref()
    }
    /// 返回链接携带的 AICH 根提示，E1 不依赖它授予分享权限。
    pub fn aich_root(&self) -> Option<[u8; 20]> {
        self.aich
    }
    /// 返回去重后的候选端点，须由调用方执行网络访问策略。
    pub fn sources(&self) -> &[SocketAddr] {
        &self.sources
    }
}
