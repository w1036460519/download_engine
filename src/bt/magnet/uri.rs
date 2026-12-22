//! 磁力参数只描述候选身份、显示名称和来源提示。解析阶段不访问网络或用户路径。
use super::Magnet;
use crate::bt::{
    BtError::{self, Magnet as Invalid},
    Result, Torrent, bt_log, tracker,
};
use percent_encoding::percent_encode_byte;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, net::SocketAddr, ops::RangeInclusive};
use url::Url;

const MAX_URI: usize = 64 * 1024;
const MAX_PEERS: usize = 64;
const MAX_SELECTIONS: usize = 1024;

// 磁链按查询参数解释加号，%2B 仍表示加号。严格拒绝无效 UTF-8，不用替换字符冒充同一地址。
fn decode(raw: &str) -> Result<String> {
    let spaces;
    let component = if raw.contains('+') {
        spaces = raw.replace('+', " ");
        &spaces
    } else {
        raw
    };
    crate::link::text_component(component)
        .map(|s| s.into_owned())
        .ok_or(Invalid)
}

// 只转义会改变磁链结构的字符。值中的等号、连续空格和 Unicode 保留原样。
fn append_field(target: &mut String, text: &str, key: bool) {
    for ch in text.chars() {
        if matches!(ch, '%' | '&' | '#' | '+') || (key && ch == '=') {
            target.push_str(percent_encode_byte(ch as u8));
        } else {
            target.push(ch);
        }
    }
}

// 只还原从文本中粘贴的协议和主机转义。路径、查询令牌和百分号编码保持原有解码语义。
fn tracker_value(raw: &str, repaired: &mut usize) -> Result<String> {
    let Some((scheme, rest)) = raw.split_once(r"\://") else {
        return decode(raw);
    };
    if !matches!(
        scheme.to_ascii_lowercase().as_str(),
        "http" | "https" | "udp"
    ) {
        return decode(raw);
    }
    let (authority, suffix) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let host = authority.replace(r"\.", ".").replace(r"]\:", "]:");
    *repaired += 1;
    decode(&format!("{scheme}://{host}{suffix}"))
}

fn v1(s: &str) -> Result<[u8; 20]> {
    let mut hash = [0; 20];
    match s.len() {
        40 => hex::decode_to_slice(s, &mut hash).map_err(|_| Invalid)?,
        32 => {
            // RFC 4648 的 8 个字符恰好还原 5 字节；btih 不允许尾部填充。
            for (chunk, out) in s
                .as_bytes()
                .as_chunks::<8>()
                .0
                .iter()
                .zip(hash.as_chunks_mut::<5>().0)
            {
                let mut group = 0u64;
                for value in chunk {
                    let n = match value.to_ascii_uppercase() {
                        b @ b'A'..=b'Z' => b - b'A',
                        b @ b'2'..=b'7' => b - b'2' + 26,
                        _ => return Err(Invalid),
                    };
                    group = (group << 5) | u64::from(n);
                }
                out.copy_from_slice(&group.to_be_bytes()[3..]);
            }
        }
        _ => return Err(Invalid),
    }
    Ok(hash)
}

fn assign<const N: usize>(slot: &mut Option<[u8; N]>, value: [u8; N]) -> Result<()> {
    if value == [0; N] || slot.is_some_and(|old| old != value) {
        return Err(Invalid);
    }
    *slot = Some(value);
    Ok(())
}

fn range(s: &str) -> Result<RangeInclusive<usize>> {
    fn index(s: &str) -> Result<usize> {
        if !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Invalid);
        }
        s.parse().map_err(|_| Invalid)
    }
    let (a, b) = s.split_once('-').unwrap_or((s, s));
    let start = index(a)?;
    let end = index(b)?;
    if end < start || end >= 262_144 {
        return Err(Invalid);
    }
    Ok(start..=end)
}

impl Magnet {
    /// 解析 BEP 9 链接。冲突的同版本标识、非完整 v2 摘要、无有效标识或越界的参数会返回 Magnet。
    /// 不自动拨号，原始链接只参与任务指纹计算。跟踪器地址可能包含私有参数，不应记录到日志。
    pub fn parse(uri: &str) -> Result<Self> {
        Self::parse_normalized(uri).map(|(magnet, _)| magnet)
    }

    /// 先拆参数，再逐项解码。保留顺序及未知字段，重新转义会改变参数边界的字符。
    pub(crate) fn parse_normalized(uri: &str) -> Result<(Self, String)> {
        Self::parse_inner(uri).inspect_err(|_| bt_log!("magnet.invalid bytes={}", uri.len()))
    }

    fn parse_inner(uri: &str) -> Result<(Self, String)> {
        let uri = uri.trim();
        if uri.len() > MAX_URI || uri.chars().any(char::is_control) {
            return Err(Invalid);
        }
        let url = Url::parse(uri).map_err(|_| Invalid)?;
        if url.scheme() != "magnet"
            || !url.cannot_be_a_base()
            || !url.path().is_empty()
            || url.fragment().is_some()
        {
            return Err(Invalid);
        }
        // 使用 URL 库提取原始查询。query_pairs() 会丢失非法字节和字面反斜杠的区别，
        // 这里先识别粘贴时产生的转义，再按字段严格解码。
        let query = url.query().ok_or(Invalid)?;
        let mut magnet = Self {
            source: [0; 32],
            v1: None,
            v2: None,
            name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            selected: Vec::new(),
        };
        let mut seen = HashSet::new();
        let (mut hints, mut repaired, mut no_port, mut excess) = (0, 0, 0, 0);
        let mut normalized = String::from("magnet:?");
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, value) = pair.split_once('=').ok_or(Invalid)?;
            let key = decode(k)?.to_ascii_lowercase();
            let value = if key == "tr" {
                hints += 1;
                tracker_value(value, &mut repaired)?
            } else {
                decode(value)?
            };
            if normalized.len() > "magnet:?".len() {
                normalized.push('&');
            }
            append_field(&mut normalized, &key, true);
            normalized.push('=');
            append_field(&mut normalized, &value, false);
            match key.as_str() {
                "xt" => {
                    let lower = value.to_ascii_lowercase();
                    if let Some(s) = lower.strip_prefix("urn:btih:") {
                        assign(&mut magnet.v1, v1(s)?)?;
                    } else if let Some(s) = lower.strip_prefix("urn:btmh:") {
                        let mut hash = [0; 32];
                        hex::decode_to_slice(s.strip_prefix("1220").ok_or(Invalid)?, &mut hash)
                            .map_err(|_| Invalid)?;
                        assign(&mut magnet.v2, hash)?;
                    }
                }
                "dn" if magnet.name.is_none() && !value.is_empty() => magnet.name = Some(value),
                "tr" => {
                    // 嵌套 URL 的查询参数可能以编码空格结尾，不允许 URL 解析器丢弃该字节。
                    let url = tracker::parse_url(&crate::link::protect_trailing_space(value))
                        .ok_or(Invalid)?;
                    if !matches!(url.scheme(), "http" | "https" | "udp") {
                        continue;
                    }
                    if url.host().is_none()
                        || !url.username().is_empty()
                        || url.password().is_some()
                        || url.fragment().is_some()
                        || url.port() == Some(0)
                    {
                        return Err(Invalid);
                    }
                    // UDP 没有可推断的默认端口。丢弃这一条提示，保留其它发现来源。
                    if url.port_or_known_default().is_none() {
                        no_port += 1;
                        continue;
                    }
                    if !tracker::valid(&url) || seen.contains(&url) {
                        continue;
                    }
                    if seen.len() == tracker::MAX_TRACKERS {
                        excess += 1;
                    } else {
                        seen.insert(url.clone());
                        magnet.trackers.push(url);
                    }
                }
                "x.pe" => {
                    let peer: SocketAddr = value.parse().map_err(|_| Invalid)?;
                    if peer.port() == 0 || peer.ip().is_unspecified() || peer.ip().is_multicast() {
                        return Err(Invalid);
                    }
                    if !magnet.peers.contains(&peer) {
                        magnet.peers.push(peer);
                    }
                }
                "so" => {
                    for s in value.split(',') {
                        if magnet.selected.len() >= MAX_SELECTIONS {
                            return Err(Invalid);
                        }
                        magnet.selected.push(range(s)?);
                    }
                }
                _ => {}
            }
            if magnet.peers.len() > MAX_PEERS {
                return Err(Invalid);
            }
        }
        if magnet.v1.is_none() && magnet.v2.is_none() {
            return Err(Invalid);
        }
        bt_log!(
            "magnet.parsed v1={} v2={} dn={} tr={hints} repaired={repaired} missing_port={no_port} excess={excess} retained={} explicit_peers={}",
            magnet.v1.is_some(),
            magnet.v2.is_some(),
            magnet.name.is_some(),
            magnet.trackers.len(),
            magnet.peers.len()
        );
        let count = |scheme: &str| {
            magnet
                .trackers
                .iter()
                .filter(|u| u.scheme() == scheme)
                .count()
        };
        bt_log!(
            "magnet.trackers http={} https={} udp={} ipv6={}",
            count("http"),
            count("https"),
            count("udp"),
            magnet
                .trackers
                .iter()
                .filter(|u| matches!(u.host(), Some(url::Host::Ipv6(_))))
                .count()
        );
        let normalized = crate::link::protect_trailing_space(normalized);
        if normalized.len() > MAX_URI {
            return Err(Invalid);
        }
        magnet.source = Sha256::digest(normalized.as_bytes()).into();
        Ok((magnet, normalized))
    }

    /// 返回磁力声明的 SHA-1，缺失时不会从 v2 摘要派生。
    pub fn info_hash_v1(&self) -> Option<[u8; 20]> {
        self.v1
    }

    /// 返回完整 SHA-256，20 字节截断值仅用于网络寻址。
    pub fn info_hash_v2(&self) -> Option<[u8; 32]> {
        self.v2
    }

    /// 仅供界面展示。名称不参与文件授权，显示时应按界面规则转义。
    pub fn display_name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// 按原顺序返回去重的 Tracker 提示。调用方仍须复核访问策略和资源隐私。
    pub fn trackers(&self) -> &[Url] {
        &self.trackers
    }

    /// 返回显式提供的数字地址。调用方仍须筛选地址和确认来源。
    pub fn peers(&self) -> &[SocketAddr] {
        &self.peers
    }

    /// 核对每个已声明的完整标识，缺失任何一侧或内容不符均拒绝。
    pub fn verify(&self, torrent: &Torrent) -> Result<()> {
        if self.v1.is_some_and(|h| torrent.info_hash_v1() != Some(h))
            || self.v2.is_some_and(|h| torrent.info_hash_v2() != Some(h))
        {
            return Err(BtError::Identity);
        }
        Ok(())
    }

    /// 根据 BEP 53 生成与 Torrent::files 同序的选择建议，缺省选中真实文件。
    /// 填充不参与选择，零长文件保留索引。越界或仅指向填充时拒绝，最终文件授权由调用方提供。
    pub fn selection(&self, torrent: &Torrent) -> Result<Vec<bool>> {
        self.verify(torrent)?;
        let mut selected = vec![self.selected.is_empty(); torrent.files().len()];
        let mut ranges = self.selected.clone();
        ranges.sort_unstable_by_key(|r| *r.start());
        let mut cursor = 0;
        for r in ranges {
            if *r.end() >= selected.len() {
                return Err(BtError::Layout);
            }
            let start = cursor.max(*r.start());
            if start <= *r.end() {
                selected[start..=*r.end()].fill(true);
                cursor = *r.end() + 1;
            }
        }
        for (take, file) in selected.iter_mut().zip(torrent.files()) {
            *take &= !file.padding;
        }
        if !selected.contains(&true) {
            return Err(BtError::Layout);
        }
        Ok(selected)
    }
}
