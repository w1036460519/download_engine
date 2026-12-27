//! 管理入口只接收地址和下载目录。按协议边界解码，文件名、判重、重启共用同一份来源。
use crate::{Error, Protocol, bt::Magnet, ed2k::Link, http};
use percent_encoding::{
    NON_ALPHANUMERIC, percent_decode_str, percent_encode_byte, utf8_percent_encode,
};
use std::borrow::Cow;

/// 不实现 Debug，避免错误链打印包含临时凭据或 Tracker 密钥的链接。
pub struct Input {
    pub protocol: Protocol,
    pub address: String,
    pub name: String,
}

/// 已校验的协议对象。添加、判重和登记可以共用，避免重复解析长磁链或 ED2K 哈希集。
/// HTTP 请求仍按原始地址构造，避免改写签名及参数顺序。
pub enum Parsed {
    Http,
    Bt(Box<Magnet>),
    Ed2k(Box<Link>),
}

/// UTF-8 字段严格校验转义。percent-encoding 默认原样保留不完整的 '%'，
/// 这里对磁链和 ED2K 的文本字段明确拒绝，HTTP 的不透明字节不走这条路径。
pub(crate) fn text_component(raw: &str) -> Option<Cow<'_, str>> {
    if raw.split('%').skip(1).any(|suffix| {
        !suffix
            .as_bytes()
            .first_chunk::<2>()
            .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
    }) {
        return None;
    }
    let decoded = percent_decode_str(raw).decode_utf8().ok()?;
    (!decoded.chars().any(char::is_control)).then_some(decoded)
}

fn recognized(text: &str) -> bool {
    text.split_once(':').is_some_and(|(scheme, _)| {
        ["http", "https", "magnet", "ed2k"]
            .iter()
            .any(|s| scheme.eq_ignore_ascii_case(s))
    })
}

/// 仅需规范化地址、展示名和协议时使用。
pub fn parse(text: &str) -> Result<Input, Error> {
    parse_context(text).map(|(input, _)| input)
}

/// 只在整条地址边界清理空白，参数内部的空格属于数据。
pub fn parse_context(text: &str) -> Result<(Input, Parsed), Error> {
    let raw = text.trim();
    if raw.is_empty() || raw.len() > 4 * 1024 * 1024 {
        return Err(Error::InvalidInput);
    }
    // 已有协议前缀的地址不能整串解码，否则签名内的 %26、%2F 会成为分隔符。
    let outer;
    let raw = if recognized(raw) {
        raw
    } else {
        outer = percent_decode_str(raw)
            .decode_utf8()
            .map_err(|_| Error::InvalidInput)?;
        outer.trim()
    };
    if raw.chars().any(char::is_control) {
        return Err(Error::InvalidInput);
    }
    let (scheme, _) = raw.split_once(':').ok_or(Error::InvalidInput)?;
    let (protocol, address, name, parsed) = if scheme.eq_ignore_ascii_case("magnet") {
        let (magnet, address) = Magnet::parse_normalized(raw).map_err(|_| Error::InvalidInput)?;
        let name = display_name(magnet.display_name().unwrap_or(""), "磁力链接");
        (Protocol::Bt, address, name, Parsed::Bt(Box::new(magnet)))
    } else if scheme.eq_ignore_ascii_case("ed2k") {
        let (link, address) = Link::parse_normalized(raw).map_err(|_| Error::InvalidInput)?;
        // 文件名参数原样参与任务身份。磁盘展示名独立清理，不改写链接。
        let name = link.name().trim().to_owned();
        (Protocol::Ed2k, address, name, Parsed::Ed2k(Box::new(link)))
    } else {
        let url = http::parse_url(raw).map_err(|_| Error::InvalidInput)?;
        let last = url
            .path_segments()
            .and_then(|mut p| p.next_back())
            .unwrap_or("");
        let name = display_name(&percent_decode_str(last).decode_utf8_lossy(), "download");
        (Protocol::Http, readable_http(&url), name, Parsed::Http)
    };
    Ok((
        Input {
            protocol,
            address,
            name,
        },
        parsed,
    ))
}

/// 保留最后一个参数编码过的尾随空白，防止再次粘贴或重启解析时被整行 trim。
pub(crate) fn protect_trailing_space(mut text: String) -> String {
    let trimmed = text.trim_end().len();
    if trimmed != text.len() {
        let encoded = utf8_percent_encode(&text[trimmed..], NON_ALPHANUMERIC).to_string();
        text.truncate(trimmed);
        text.push_str(&encoded);
    }
    text
}

#[derive(Clone, Copy)]
enum Escapes {
    Readable,
    Identity,
}

/// URL 已完成结构解析。只选择可以还原的转义，解码和重新编码都由 percent-encoding 完成。
/// 直接解码整条 URL 会丢失 '/' 与 '%2F' 的区别，按表单重组则会改写 '+' 和签名。
fn http_escapes(raw: &str, mode: Escapes) -> String {
    let mut output = Vec::with_capacity(raw.len());
    let mut copied = 0;
    for (index, _) in raw.match_indices('%') {
        let Some(token) = raw.get(index..index + 3) else {
            continue;
        };
        let mut decoded = percent_decode_str(token);
        // 非法转义由库原样输出多个字节，保持原文。
        let (Some(byte), None) = (decoded.next(), decoded.next()) else {
            continue;
        };
        output.extend_from_slice(&raw.as_bytes()[copied..index]);
        match mode {
            Escapes::Readable if byte == b' ' || !byte.is_ascii() => output.push(byte),
            Escapes::Readable => output.extend_from_slice(token.as_bytes()),
            Escapes::Identity if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) => {
                output.push(byte)
            }
            Escapes::Identity => output.extend_from_slice(percent_encode_byte(byte).as_bytes()),
        }
        copied = index + token.len();
    }
    output.extend_from_slice(&raw.as_bytes()[copied..]);
    String::from_utf8(output).unwrap_or_else(|_| raw.to_owned())
}

/// URL 库重建的请求必须字节一致，否则保留原始转义，避免改坏签名。
fn readable_http(url: &http::Url) -> String {
    let raw = url.as_str();
    if raw.contains('%') {
        let decoded = protect_trailing_space(http_escapes(raw, Escapes::Readable));
        if !decoded.chars().any(char::is_control) && http::Url::parse(&decoded).as_ref() == Ok(url)
        {
            return decoded;
        }
    }
    raw.to_owned()
}

fn display_name(name: &str, fallback: &str) -> String {
    let clean = name
        .trim()
        .replace(|c: char| c.is_control() || r#"<>:"/\|?*"#.contains(c), "_");
    if matches!(clean.as_str(), "" | "." | "..") {
        fallback.to_owned()
    } else {
        clean
    }
}

/// URL 解析器已统一主机、默认端口、空格和 Unicode。仅比较时合并非保留字符，
/// 例如 %7E 与 ~。%2F、%26、%25 等必须保持编码，且不改变 query 顺序。
pub(crate) fn http_identity(url: &http::Url) -> String {
    http_escapes(url.as_str(), Escapes::Identity)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encoded_and_readable_addresses_converge_without_decoding_structural_characters() {
        for (a, b) in [
            (
                "HTTPS://EXAMPLE.COM:443/中文 文件",
                "https://example.com/%E4%B8%AD%E6%96%87%20%E6%96%87%E4%BB%B6",
            ),
            (
                "https%3A%2F%2Fexample.com%2Fa%252Fb",
                "https://example.com/a%2Fb",
            ),
            (
                "magnet:?xt=urn:btih:387ac91166be0de3f6ab61abc032c9f12e3531c1&dn=中文",
                "magnet:?xt=urn%3Abtih%3A387ac91166be0de3f6ab61abc032c9f12e3531c1&dn=%E4%B8%AD%E6%96%87",
            ),
            (
                "ed2k://|file|中文|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                "ed2k://|file|%E4%B8%AD%E6%96%87|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
            ),
        ] {
            let x = parse(a).unwrap();
            let y = parse(b).unwrap();
            assert_eq!(x.address, y.address);
            assert_eq!(x.name, y.name);
            assert_eq!(parse(&x.address).unwrap().address, x.address);
        }
        assert_eq!(
            parse("https://example.org/%E4%B8%AD%20a?key=%26x")
                .unwrap()
                .address,
            "https://example.org/中 a?key=%26x"
        );
        assert_eq!(
            parse("https://example.org/%FF%20").unwrap().address,
            "https://example.org/%FF%20"
        );
        let id = |s| http_identity(&http::Url::parse(s).unwrap());
        assert_ne!(id("https://a/a%2Fb"), id("https://a/a/b"));
        assert_ne!(id("https://a/?q=%26x"), id("https://a/?q=&x"));
        assert_eq!(id("https://a/%7e"), id("https://a/~"));
    }

    #[test]
    fn http_keeps_whitespace_order_fragment_and_exact_signed_request_bytes() {
        let raw =
            "https://EXAMPLE.org:443/one%20%20two?x=  a  &x=%20b%20&sig=A%2fb%26B%3D%252B+%2B#one";
        let (input, Parsed::Http) = parse_context(&format!(" \t{raw}\r\n")).unwrap() else {
            panic!("expected HTTP");
        };
        assert_eq!(input.protocol, Protocol::Http);
        assert_eq!(input.name, "one  two");
        assert_eq!(
            input.address,
            "https://example.org/one  two?x=  a  &x= b &sig=A%2fb%26B%3D%252B+%2B#one"
        );
        let canonical = http::Url::parse(raw).unwrap();
        assert_eq!(http::Url::parse(&input.address).unwrap(), canonical);
        let identity = |raw: &str| http_identity(&http::Url::parse(raw).unwrap());
        assert_ne!(identity(raw), identity(&raw.replace("#one", "#two")));
        assert_ne!(
            identity(raw),
            identity(&raw.replace("x=  a  &x=%20b%20", "x=%20b%20&x=  a  "))
        );
        assert_ne!(identity("https://x/?q=A+B"), identity("https://x/?q=A B"));
        assert_eq!(identity("https://x/a%2fb"), identity("https://x/a%2Fb"));
        for raw in [
            "https://x/?key=a%20b%20",
            "https://x/%FF%20?key=A%26B",
            "https://x/?q=%252B%3D%25%26",
            "https://x/?q=bad%z%2",
        ] {
            let saved = parse(raw).unwrap().address;
            assert_eq!(http::Url::parse(&saved), http::Url::parse(raw));
            assert_eq!(parse(&saved).unwrap().address, saved);
        }
    }

    #[test]
    fn magnet_preserves_each_field_and_only_repairs_literal_tracker_escapes() {
        let base = "magnet:?xt=urn:btih:387ac91166be0de3f6ab61abc032c9f12e3531c1";
        let raw = format!(
            r"{base}&dn=  中+%2B  文  &a%3Db=%23%26%25%2B&tr=https\://example.org/t?k= a  &last=%20x%20"
        );
        let (input, Parsed::Bt(magnet)) = parse_context(&raw).unwrap() else {
            panic!("expected magnet");
        };
        assert_eq!(input.protocol, Protocol::Bt);
        assert_eq!(magnet.display_name(), Some("  中 +  文  "));
        assert_eq!(magnet.trackers()[0].query(), Some("k=%20a%20%20"));
        assert_eq!(
            input.address,
            format!(
                "{base}&dn=  中 %2B  文  &a%3Db=%23%26%25%2B&tr=https://example.org/t?k= a  &last= x%20"
            )
        );
        assert_eq!(parse(&input.address).unwrap().address, input.address);
        let encoded = utf8_percent_encode(&raw, NON_ALPHANUMERIC).to_string();
        assert_eq!(parse(&encoded).unwrap().address, input.address);
        for invalid in [
            "dn=%",
            "dn=%xx",
            "dn=%FF",
            "dn=%0D",
            "tr=http%5C://example.org",
            "xt=%FF",
            "xt",
            "tr=unce",
            "tr=",
            "tr=http://user:pw@example.org",
            "x.pe=bad",
            "broken",
            "bad=%FF",
            "%FF=value",
        ] {
            assert_eq!(parse(&format!("{base}&{invalid}")).unwrap().address, base);
        }
        for invalid in ["dn=foo#bar", "so=%FF", "so"] {
            assert!(parse(&format!("{base}&{invalid}")).is_err());
        }
    }

    #[test]
    fn ed2k_keeps_literal_plus_and_filename_edge_spaces_without_creating_fields() {
        const HASH: &str = "BDE52CB31DE33E46245E05FBDBD6FB24";
        let raw = format!("  ED2K://|FILE|  中+  文%25%20|1|{HASH}|/  ");
        let (input, Parsed::Ed2k(link)) = parse_context(&raw).unwrap() else {
            panic!("expected ED2K");
        };
        assert_eq!(input.protocol, Protocol::Ed2k);
        assert_eq!(link.name(), "  中+  文% ");
        assert_eq!(
            input.address,
            format!("ed2k://|file|  中+  文%25 |1|{HASH}|/")
        );
        assert_eq!(parse(&input.address).unwrap().address, input.address);
        for bad in ["x%7Cy", "x%2Fy", "x%5Cy", "a%", "%09a", "..%20", "%FF"] {
            assert!(parse(&format!("ed2k://|file|{bad}|1|{HASH}|/")).is_err());
        }
    }
}
