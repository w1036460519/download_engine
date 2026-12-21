//! 受限的 HTTP/1 响应解析。只接受无内容编码的单一表示，分帧歧义在改动文件前拒绝。
use super::{HttpError, Result, Resume, connect::Socket};
use crate::{Bandwidth, Direction, storage::Evidence};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use url::{Position, Url};

pub(super) const MAX_HEAD: usize = 32 * 1024;
pub(super) const MAX_FIELDS: usize = 96;
const MAX_INFORMATIONAL: usize = 8;

// 收到正文后，尾部字段不能重新定义分帧、表示或续传条件。
pub(super) fn forbidden_trailer(name: &str) -> bool {
    [
        "content-length",
        "content-range",
        "etag",
        "content-encoding",
        "transfer-encoding",
    ]
    .iter()
    .any(|key| name.eq_ignore_ascii_case(key))
}

pub(super) struct Http1 {
    pub(super) reader: BufReader<Box<dyn Socket>>,
    pub idle: Duration,
    bandwidth: Bandwidth,
}

pub(super) struct Response {
    pub status: u16,
    retry_after: Option<Duration>,
    pub location: Option<String>,
    length: Option<u64>,
    tag: Option<String>,
    range: Option<String>,
    chunked: bool,
    encoded: bool,
}

pub(super) struct Body {
    pub total: Option<u64>,
    pub offset: u64,
    pub evidence: Option<Evidence>,
    pub framing: Framing,
}
pub(super) enum Framing {
    Fixed(u64),
    Chunked { left: u64, separator: bool },
    Close,
    End,
}

fn number(s: &str) -> Result<u64> {
    if s.is_empty() || !s.as_bytes().iter().all(u8::is_ascii_digit) {
        return Err(HttpError::Header);
    }
    s.parse().map_err(|_| HttpError::Header)
}

pub(super) fn strong_tag(value: &str) -> bool {
    let bytes = value.as_bytes();
    (2..=1024).contains(&bytes.len())
        && bytes.first() == Some(&b'"')
        && bytes.last() == Some(&b'"')
        && bytes[1..bytes.len() - 1]
            .iter()
            .all(|&b| b > 32 && b != b'"' && b != 127)
}

fn retry_after(value: &str) -> Result<Duration> {
    let value = value.trim_matches([' ', '\t']);
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        // 数值溢出不能变成短延迟。
        return Ok(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let date = httpdate::parse_http_date(value).map_err(|_| HttpError::Header)?;
    Ok(date
        .duration_since(std::time::SystemTime::now())
        .unwrap_or_default())
}

#[test]
fn server_wait_supports_http_dates_and_rejects_conflicting_fields() {
    assert_eq!(retry_after(" 12\t"), Ok(Duration::from_secs(12)));
    assert_eq!(
        retry_after("99999999999999999999999999999"),
        Ok(Duration::from_secs(u64::MAX))
    );
    assert_eq!(
        retry_after("Fri, 31 Dec 1999 23:59:59 GMT"),
        Ok(Duration::ZERO)
    );
    let future = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(3600));
    assert!(retry_after(&future).unwrap() > Duration::from_secs(3500));
    assert_eq!(retry_after("-5"), Err(HttpError::Header));
    assert!(matches!(
        Response::parse(b"HTTP/1.1 429 Slow\r\nRetry-After: 2\r\nRetry-After: 3\r\n\r\n"),
        Err(HttpError::Header)
    ));
}

impl Response {
    pub fn error(&self) -> HttpError {
        match self.retry_after {
            Some(delay) => HttpError::RetryAfter {
                status: self.status,
                delay,
            },
            None => HttpError::Status(self.status),
        }
    }

    fn parse(bytes: &[u8]) -> Result<Self> {
        let mut slots = [httparse::EMPTY_HEADER; MAX_FIELDS];
        let mut head = httparse::Response::new(&mut slots);
        if head.parse(bytes).map_err(|_| HttpError::Header)?
            != httparse::Status::Complete(bytes.len())
        {
            return Err(HttpError::Header);
        }
        let field = |name: &str| -> Result<Option<&str>> {
            let mut values = head
                .headers
                .iter()
                .filter(|h| h.name.eq_ignore_ascii_case(name));
            let first = values.next();
            if values.next().is_some() {
                return Err(HttpError::Header);
            }
            first
                .map(|h| std::str::from_utf8(h.value).map_err(|_| HttpError::Header))
                .transpose()
        };
        Self::from_fields(
            head.code.ok_or(HttpError::Header)?,
            head.version == Some(1),
            field,
        )
    }

    pub(super) fn from_fields<'a>(
        status: u16,
        allow_chunked: bool,
        field: impl Fn(&str) -> Result<Option<&'a str>>,
    ) -> Result<Self> {
        let length = field("content-length")?.map(number).transpose()?;
        let chunked = match field("transfer-encoding")? {
            None => false,
            Some(_) if length.is_some() || !allow_chunked => {
                return Err(HttpError::Header);
            }
            Some(v) if v.eq_ignore_ascii_case("chunked") => true,
            _ => return Err(HttpError::Encoding),
        };
        Ok(Self {
            status,
            retry_after: if super::retryable_status(status) {
                field("retry-after")?.map(retry_after).transpose()?
            } else {
                None
            },
            location: field("location")?.map(str::to_owned),
            length,
            chunked,
            tag: field("etag")?.filter(|v| strong_tag(v)).map(str::to_owned),
            range: field("content-range")?.map(str::to_owned),
            encoded: field("content-encoding")?
                .is_some_and(|v| !v.eq_ignore_ascii_case("identity")),
        })
    }

    // 只接受完整、明确的单一区间。HTTP/1 和 HTTP/2 使用同一套检查。
    pub(super) fn interval(&self, start: u64, end: Option<u64>) -> Result<(u64, Option<&str>)> {
        if self.encoded {
            return Err(HttpError::Encoding);
        }
        let (unit, range) = self
            .range
            .as_deref()
            .and_then(|s| s.split_once(' '))
            .ok_or(HttpError::Range)?;
        let (span, total) = range.split_once('/').ok_or(HttpError::Range)?;
        let (first, last) = span.split_once('-').ok_or(HttpError::Range)?;
        let total = number(total)?;
        let wanted = end.unwrap_or(total).min(total);
        if self.status != 206
            || !unit.eq_ignore_ascii_case("bytes")
            || start >= wanted
            || number(first)? != start
            || number(last)?.checked_add(1) != Some(wanted)
            || self.length.is_some_and(|n| n != wanted - start)
        {
            return Err(HttpError::Range);
        }
        Ok((total, self.tag.as_deref()))
    }

    pub(super) fn framing(&self) -> Framing {
        if self.chunked {
            Framing::Chunked {
                left: 0,
                separator: false,
            }
        } else if let Some(n) = self.length {
            Framing::Fixed(n)
        } else {
            Framing::Close
        }
    }

    pub fn body(self, resume: Option<&Resume>, representation: String) -> Result<Body> {
        if self.encoded {
            return Err(HttpError::Encoding);
        }
        let (offset, total) = match self.status {
            200 if self.range.is_none() => (0, self.length),
            206 => {
                let old = resume.ok_or(HttpError::Range)?;
                let (total, tag) = self.interval(old.offset, None)?;
                if total != old.total
                    || tag != Some(old.tag.as_str())
                    || representation != old.representation
                {
                    return Err(HttpError::Range);
                }
                (old.offset, Some(old.total))
            }
            _ => return Err(HttpError::Range),
        };
        let framing = self.framing();
        let evidence = self
            .tag
            .filter(|_| total.is_some())
            .map(|strong_etag| Evidence::Http {
                representation,
                strong_etag,
            });
        Ok(Body {
            offset,
            total,
            evidence,
            framing,
        })
    }
}

impl Http1 {
    pub fn new(socket: Box<dyn Socket>, bandwidth: Bandwidth, idle: Duration) -> Self {
        Self {
            reader: BufReader::with_capacity(8192, socket),
            bandwidth,
            idle,
        }
    }

    // 单条头部先获控制预算才进入写队列或解析器。正文进入文件缓冲时另按实际字节扣费。
    async fn admit(&mut self, direction: Direction, n: usize) -> Result<()> {
        self.bandwidth
            .control_message(direction, n, &CancellationToken::new(), || Ok(()))
            .await?;
        Ok(())
    }

    pub async fn request(
        &mut self,
        url: &Url,
        get: super::Get<'_>,
        admission: &crate::transfer::RequestLease,
    ) -> Result<Response> {
        self.get(url, Some((get, admission))).await
    }

    async fn get(
        &mut self,
        url: &Url,
        transfer: Option<(super::Get<'_>, &crate::transfer::RequestLease)>,
    ) -> Result<Response> {
        let target = &url[Position::BeforePath..Position::AfterQuery];
        let authority = &url[Position::BeforeHost..Position::AfterPort];
        let mut request = format!(
            "GET {target} HTTP/1.1\r\nHost: {authority}\r\nAccept-Encoding: identity\r\nConnection: close\r\n"
        );
        if let Some((get, _)) = &transfer
            && let Some(range) = get.header()
        {
            request.push_str(&format!("Range: {range}\r\n"));
            if let Some(tag) = get.tag()? {
                request.push_str(&format!("If-Range: {tag}\r\n"));
            }
        }
        request.push_str("\r\n");
        if request.len() > MAX_HEAD {
            return Err(HttpError::Header);
        }
        self.admit(Direction::Upload, request.len()).await?;
        if let Some((_, admission)) = transfer {
            super::exchange::check_start(&self.bandwidth, admission).await?;
        }
        timeout(self.idle, async {
            let stream = self.reader.get_mut();
            stream.write_all(request.as_bytes()).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| HttpError::Timeout)??;
        for _ in 0..=MAX_INFORMATIONAL {
            let bytes = timeout(self.idle, self.lines())
                .await
                .map_err(|_| HttpError::Timeout)??;
            self.admit(Direction::Download, bytes.len()).await?;
            let head = Response::parse(&bytes)?;
            if head.status >= 200 {
                return Ok(head);
            }
            if head.status == 101 || head.status < 100 {
                return Err(HttpError::Header);
            }
        }
        Err(HttpError::Header)
    }

    async fn line(&mut self, buf: &mut Vec<u8>) -> Result<usize> {
        let room = MAX_HEAD.checked_sub(buf.len()).ok_or(HttpError::Header)?;
        if room < 2 {
            return Err(HttpError::Header);
        }
        let n = (&mut self.reader)
            .take(room as u64)
            .read_until(b'\n', buf)
            .await?;
        if n == 0 {
            return Err(HttpError::Incomplete);
        }
        if n < 2 || !buf.ends_with(b"\r\n") {
            return Err(HttpError::Header);
        }
        Ok(n)
    }
    async fn lines(&mut self) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        while self.line(&mut data).await? != 2 {}
        Ok(data)
    }

    async fn chunk(&mut self, separator: bool) -> Result<(u64, usize)> {
        let mut buf = Vec::new();
        if separator && self.line(&mut buf).await? != 2 {
            return Err(HttpError::Header);
        }
        let start = buf.len();
        self.line(&mut buf).await?;
        let line = &buf[start..];
        if !line.first().is_some_and(u8::is_ascii_hexdigit) {
            return Err(HttpError::Header);
        }
        let size = match httparse::parse_chunk_size(line) {
            Ok(httparse::Status::Complete((n, size))) if n == line.len() => size,
            _ => return Err(HttpError::Header),
        };
        let mut overhead = buf.len();
        if size == 0 {
            let trailers = self.lines().await?;
            overhead += trailers.len();
            let mut fields = [httparse::EMPTY_HEADER; MAX_FIELDS];
            let Ok(httparse::Status::Complete((n, fields))) =
                httparse::parse_headers(&trailers, &mut fields)
            else {
                return Err(HttpError::Header);
            };
            if n != trailers.len() || fields.iter().any(|field| forbidden_trailer(field.name)) {
                return Err(HttpError::Header);
            }
        }
        Ok((size, overhead))
    }
    // 只窥视有界协议缓冲。正文在 RequestLease 获得令牌后才会被消费。
    pub async fn available(&mut self, framing: &mut Framing) -> Result<usize> {
        let left = match framing {
            Framing::End | Framing::Fixed(0) => return Ok(0),
            Framing::Fixed(n) => *n,
            Framing::Close => u64::MAX,
            Framing::Chunked { left, separator } => {
                if *left == 0 {
                    let (size, n) = timeout(self.idle, self.chunk(*separator))
                        .await
                        .map_err(|_| HttpError::Timeout)??;
                    self.admit(Direction::Download, n).await?;
                    *left = size;
                    *separator = true;
                    if *left == 0 {
                        *framing = Framing::End;
                        return Ok(0);
                    }
                }
                *left
            }
        };
        let data = timeout(self.idle, self.reader.fill_buf())
            .await
            .map_err(|_| HttpError::Timeout)??;
        if data.is_empty() && !matches!(framing, Framing::Close) {
            return Err(HttpError::Incomplete);
        }
        Ok(left.min(data.len() as u64) as usize)
    }

    pub fn consume(&mut self, framing: &mut Framing, n: usize) {
        self.reader.consume(n);
        if let Framing::Fixed(left) | Framing::Chunked { left, .. } = framing {
            *left -= n as u64;
        }
    }
}

// 只接收有界控制响应。与文件下载共用请求、头和分块边界检查，禁止跳转和内容解压。
pub(crate) async fn control_get(
    url: &Url,
    address: std::net::SocketAddr,
    tls: &tokio_rustls::TlsConnector,
    bandwidth: Bandwidth,
    idle: Duration,
    limit: usize,
    meter: &crate::bandwidth::Meter,
) -> Result<Vec<u8>> {
    let socket = tokio::net::TcpStream::connect(address).await?;
    let socket = crate::bandwidth::Counted::new(socket, &bandwidth.sockets.tracker_http);
    let socket = crate::bandwidth::Counted::new(socket, meter);
    let stream: Box<dyn Socket> = match url.scheme() {
        "https" => {
            use tokio_rustls::rustls::pki_types::ServerName;
            let name = match url.host().ok_or(HttpError::Address)? {
                url::Host::Domain(host) => {
                    ServerName::try_from(host.to_owned()).map_err(|_| HttpError::Address)?
                }
                url::Host::Ipv4(ip) => ServerName::IpAddress(ip.into()),
                url::Host::Ipv6(ip) => ServerName::IpAddress(ip.into()),
            };
            Box::new(tls.connect(name, socket).await?)
        }
        "http" => Box::new(socket),
        _ => return Err(HttpError::Address),
    };
    let mut conn = Http1::new(stream, bandwidth, idle);
    let response = conn.get(url, None).await?;
    if response.status != 200 {
        return Err(HttpError::Status(response.status));
    }
    if response.encoded
        || response.range.is_some()
        || response.length.is_some_and(|n| n > limit as u64)
    {
        return Err(HttpError::Header);
    }
    let mut framing = response.framing();
    let mut result = Vec::new();
    loop {
        let n = conn.available(&mut framing).await?;
        if n == 0 {
            return Ok(result);
        }
        if n > limit - result.len() {
            return Err(HttpError::Header);
        }
        conn.admit(Direction::Download, n).await?;
        result.extend_from_slice(&conn.reader.buffer()[..n]);
        conn.consume(&mut framing, n);
    }
}
