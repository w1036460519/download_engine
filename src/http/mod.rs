//! 同一 URL 下的 HTTP/1.1 与 HTTP/2 驱动。URL 由调用方保管，任务和断点仅保存其摘要及续传必要信息。
mod body;
mod connect;
mod exchange;
mod mux;
mod piece;
mod ranges;
mod schedule;
pub(crate) use piece::HttpLayout;
pub use piece::HttpPiece;
pub(crate) use schedule::Attempt;
pub use schedule::RetryPolicy;
mod wire;
pub(crate) use wire::control_get;

use crate::{
    Direction, EngineHandle, Error, Protocol, TaskId, TaskKey,
    controller::{Command, Lease, Outcome, Probe},
    network::{ChannelLease, NetworkError},
    storage::{Evidence, Layout},
    transfer::DiskId,
};
use exchange::{Get, Wire};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet, io, net::SocketAddr, num::NonZeroUsize, path::PathBuf, sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tokio_rustls::{
    TlsConnector,
    rustls::{self, RootCertStore},
};
pub use url::Url;
pub(crate) const MAX_URL_BYTES: usize = wire::MAX_HEAD;

pub(crate) fn retryable_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

/// 策略收到 None 时决定是否允许解析此目标，收到 Some 时复核实际拨号地址。
/// 每次重定向都重新执行两次检查。拒绝所有地址时不会尝试连接。
pub type TargetPolicy = Arc<dyn Fn(&Url, Option<SocketAddr>) -> bool + Send + Sync>;

/// 单源驱动配置。内核现有的连接、内存、正文和控制消息预算仍然生效。
#[derive(Clone)]
pub struct Config {
    pub block_size: NonZeroUsize, // 单次正文窗口，和 HTTP Range 大小无关
    pub max_redirects: u8,        // 0 表示不跟随重定向
    pub idle_timeout: Duration,   // DNS、读写及响应头时限，正文限速等待不计入空闲时间
    pub policy: TargetPolicy,     // 必须由应用明确批准目标及地址
}

/// 请求失败不删除任务或文件。错误中不回显 URL、查询字符串和服务器提供的文本。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpError {
    Kernel(Error),                               // 任务、存储或窗口拒绝
    Network(NetworkError),                       // 路由或握手失败
    Address,                                     // 非 HTTP(S)、含用户凭据或 URL 不合法
    Policy,                                      // 目标被拒绝或 HTTPS 降级
    Redirect,                                    // 重定向缺少有效地址、成环或超限
    Status(u16),                                 // 未接受的终态响应码
    RetryAfter { status: u16, delay: Duration }, // 由上层按预算决定是否重试
    Header,                                      // 响应头或分帧不合法
    Encoding,                                    // 不支持的传输或内容编码
    Range,                                       // 无法证明区间、表示和已同步前缀匹配
    Incomplete,                                  // 声明的正文或分块未完整结束
    Cancelled,                                   // 任务或网络通道撤销
    Timeout,                                     // 读写空闲或整个请求达到调用方截止时间
    Io(io::ErrorKind),                           // 传输或控制预算错误
}
impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Kernel(e) => e.fmt(f),
            Self::Network(e) => e.fmt(f),
            Self::Status(n) => write!(f, "HTTP 请求返回 {n}"),
            Self::RetryAfter { status, delay } => {
                write!(f, "HTTP 请求返回 {status}，建议等待 {delay:?}")
            }
            Self::Io(kind) => write!(f, "HTTP 传输失败 {kind:?}"),
            Self::Address => f.write_str("无效的 HTTP 地址"),
            Self::Policy => f.write_str("目标不符合访问策略"),
            Self::Redirect => f.write_str("重定向无效或超出上限"),
            Self::Header => f.write_str("HTTP 消息格式错误"),
            Self::Encoding => f.write_str("不支持该响应编码"),
            Self::Range => f.write_str("续传区间或表示版本不匹配"),
            Self::Incomplete => f.write_str("响应提前结束"),
            Self::Cancelled => f.write_str("HTTP 任务已撤销"),
            Self::Timeout => f.write_str("HTTP 请求超时"),
        }
    }
}
impl std::error::Error for HttpError {}
impl From<Error> for HttpError {
    fn from(e: Error) -> Self {
        Self::Kernel(e)
    }
}
impl From<NetworkError> for HttpError {
    fn from(e: NetworkError) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for HttpError {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::Interrupted => Self::Cancelled,
            io::ErrorKind::TimedOut => Self::Timeout,
            kind => Self::Io(kind),
        }
    }
}
type Result<T> = std::result::Result<T, HttpError>;

/// 可跨任务复用的无凭据客户端，协议逻辑、重定向和区间判断均在本模块执行。
#[derive(Clone)]
pub struct Client {
    config: Config,
    tls: TlsConnector,
    profile: u64,
    parallelism: NonZeroUsize,
}

/// 校验管理入口和实际下载使用的同一个地址。片段先参与任务判重，发送前才移除。
pub(crate) fn parse_url(raw: &str) -> Result<Url> {
    let raw = raw.trim();
    if raw.chars().any(char::is_control) {
        return Err(HttpError::Address);
    }
    validate(Url::parse(raw).map_err(|_| HttpError::Address)?)
}

fn validate(url: Url) -> Result<Url> {
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port() == Some(0)
        || url.as_str().len() > MAX_URL_BYTES
    {
        return Err(HttpError::Address);
    }
    Ok(url)
}

fn without_fragment(mut url: Url) -> Url {
    url.set_fragment(None);
    url
}

pub(crate) fn creation_key(raw: &str, output: &std::path::Path) -> Result<(Url, TaskKey)> {
    let (url, fingerprint) = request_source(raw)?;
    let key = TaskKey {
        protocol: Protocol::Http,
        fingerprint,
        destination: output.to_str().ok_or(Error::InvalidInput)?.to_owned(),
    };
    Ok((url, key))
}

// 身份统一解码，实际发送保留 URL 的分隔符和签名参数。
fn request_source(raw: &str) -> Result<(Url, String)> {
    let url = parse_url(raw)?;
    // 锚点仍区分用户输入的两个地址，只在生成网络请求时去除。
    let identity = crate::link::http_identity(&url);
    let fingerprint = format!("http2:{}", hex::encode(Sha256::digest(identity.as_bytes())));
    Ok((without_fragment(url), fingerprint))
}

// 规范化后的最终 URL 只用于重定向检测和续传表示校验，无权代替原始请求绑定任务。
fn representation_digest(url: &Url) -> String {
    format!(
        "http1:{}",
        hex::encode(Sha256::digest(url.as_str().as_bytes()))
    )
}

struct Transfer<'a> {
    h: &'a EngineHandle,
    probe: &'a Probe,
    id: TaskId,
    disk: DiskId,
    attempt: &'a Attempt,
    // 网络 future 退出时仍保留下载名额，收尾完毕后才能启动下一轮。
    download: tokio::sync::OnceCell<Lease>,
}

impl Transfer<'_> {
    async fn lease(&self) -> Result<Lease> {
        Ok(self
            .download
            .get_or_try_init(|| self.h.download_ready(self.id))
            .await?
            .clone())
    }
}

pub(crate) fn connector(roots: RootCertStore, h2: bool) -> Result<TlsConnector> {
    if roots.is_empty() {
        return Err(Error::InvalidInput.into());
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::InvalidInput)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if h2 {
        tls.alpn_protocols.push(b"h2".to_vec());
    }
    tls.alpn_protocols.push(b"http/1.1".to_vec());
    Ok(Arc::new(tls).into())
}

impl Client {
    /// 设置单任务同时接收的区间上限，返回更新后的客户端。默认单流。
    /// 超过一条时用有界 Range 探测，遇到不支持区间或缺少强验证器的来源改为完整 GET。
    /// 每个区间仍须获得连接和内存许可，上限不预留名额或带宽。
    pub fn with_parallelism(mut self, parallelism: NonZeroUsize) -> Self {
        self.parallelism = parallelism.min(NonZeroUsize::new(piece::MAX_PIECES).unwrap());
        self
    }

    /// 使用 WebPKI 根证书集。零超时或无法表达的截止时间返回配置错误。
    pub fn new(config: Config) -> Result<Self> {
        Self::with_roots(
            config,
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect(),
        )
    }

    /// 使用调用方提供的 DER 根证书替换默认信任集，保留证书链及主机名验证。
    pub fn with_trusted_roots(config: Config, certificates: Vec<Vec<u8>>) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for der in certificates {
            roots.add(der.into()).map_err(|_| Error::InvalidInput)?;
        }
        Self::with_roots(config, roots)
    }

    fn with_roots(config: Config, roots: RootCertStore) -> Result<Self> {
        if roots.is_empty()
            || config.idle_timeout.is_zero()
            || Instant::now().checked_add(config.idle_timeout).is_none()
        {
            return Err(Error::InvalidInput.into());
        }
        Ok(Self {
            config,
            tls: connector(roots, true)?,
            profile: mux::profile()?,
            parallelism: NonZeroUsize::MIN,
        })
    }

    fn validate_window(&self, h: &EngineHandle) -> Result<()> {
        // 在建任务和重试时都校验，避免因窗口变小而在撤销旧断点后才发现无法提交请求。
        if self.config.block_size.get() > h.max_request_bytes() {
            return Err(Error::InvalidInput.into());
        }
        Ok(())
    }

    fn check_target(&self, url: &Url) -> Result<()> {
        if !(self.config.policy)(url, None) {
            return Err(HttpError::Policy);
        }
        Ok(())
    }

    /// 创建或查询同一 URL 和期望路径的任务。父目录须存在，重名时自动编号，实际路径由 EngineHandle::http_output 返回。
    /// 仅创建持久化任务。网络工作由 run 启动，暂停状态不会被重复添加覆盖。
    pub async fn add(
        &self,
        h: &EngineHandle,
        url: &str,
        output: PathBuf,
        paused: bool,
    ) -> Result<TaskId> {
        self.add_with_input(h, url, output, paused, None).await
    }

    pub(crate) async fn add_with_input(
        &self,
        h: &EngineHandle,
        url: &str,
        output: PathBuf,
        paused: bool,
        input: Option<crate::controller::TaskInput>,
    ) -> Result<TaskId> {
        self.validate_window(h)?;
        let (url, key) = creation_key(url, &output)?;
        self.check_target(&url)?;
        let op = h
            .management()
            .submit_with_input(
                Command::AddLayout {
                    key,
                    layout: Layout::Stream(output),
                    paused,
                },
                None,
                input,
            )
            .await?;
        match op.wait().await? {
            Outcome::Added(id) => Ok(id),
            _ => Err(Error::InvalidStore.into()),
        }
    }

    pub(crate) async fn check_source(&self, h: &EngineHandle, id: TaskId, raw: &str) -> Result<()> {
        self.validate_window(h)?;
        let (url, fingerprint) = request_source(raw)?;
        self.check_target(&url)?;
        Ok(h.check_http(id, fingerprint).await?)
    }

    /// 执行一次受控下载。继续或重启时传入同一任务、原始 URL、磁盘号和新的单调截止时间。
    /// 成功表示文件已完成并提交。失败保留可靠断点，不自动重试。截止时间不截断已开始的完成事务。
    pub async fn run(
        &self,
        h: &EngineHandle,
        id: TaskId,
        url: &str,
        disk: DiskId,
        deadline: Instant,
    ) -> Result<()> {
        self.run_until(
            h,
            id,
            url,
            disk,
            &Attempt::new(deadline, None, 0),
            std::future::pending(),
        )
        .await
    }

    pub(crate) async fn run_until(
        &self,
        h: &EngineHandle,
        id: TaskId,
        raw: &str,
        disk: DiskId,
        attempt: &Attempt,
        stop: impl Future<Output = ()>,
    ) -> Result<()> {
        self.validate_window(h)?;
        let deadline = attempt.deadline;
        let (url, fingerprint) = request_source(raw)?;
        if Instant::now() >= deadline {
            return Err(HttpError::Timeout);
        }
        let probe = h.http_probe(id, fingerprint).await?;
        let job = Transfer {
            h,
            probe: &probe,
            id,
            disk,
            attempt,
            download: tokio::sync::OnceCell::new(),
        };
        // 持久化失败时，控制器先回复错误再撤销网络。同一轮就绪时保留原始错误。
        let received = tokio::select! {
            biased;
            res=timeout_at(deadline,self.receive(&job,url))=>res.unwrap_or(Err(HttpError::Timeout)),
            _=probe.run().cancelled()=>Err(HttpError::Cancelled),
            _=stop=>Err(HttpError::Cancelled),
        };
        // 暂停时写盘可能比取消信号先返回。只有本轮传输凭证失效才按取消处理。
        let result = match received {
            Ok(lease) => h.complete(&lease).await.map_err(HttpError::from),
            Err(error) => {
                if let Some(lease) = job.download.get()
                    && !matches!(
                        error,
                        HttpError::Kernel(Error::Storage | Error::InvalidStore | Error::Closed)
                    )
                    && let Err(e) = h.drain_http(lease).await
                    && !matches!(e, Error::Stale | Error::Closed)
                {
                    return Err(e.into());
                }
                Err(error)
            }
        };
        match result {
            Err(HttpError::Kernel(Error::Stale)) => Err(HttpError::Cancelled),
            other => other,
        }
    }

    async fn receive(&self, job: &Transfer<'_>, mut url: Url) -> Result<Lease> {
        let mut resume = job.h.http_layout(job.id).await?;
        if let Some(layout) = &mut resume {
            layout.restore(layout.length())?;
            // 最后一片已经同步，可能只剩完成事务没有提交。
            if layout.complete() {
                return job.lease().await;
            }
        }
        let mut seen = HashSet::new();
        let mut fresh = false;
        let mut redirects = 0u8;
        let epoch = job.h.network().direct_http()?.0;
        if job.probe.run().is_blocked() {
            return Err(Error::Blocked.into());
        }
        loop {
            exchange::wait_enabled(&job.h.bandwidth(), job.probe.run()).await?;
            self.check_target(&url)?;
            let representation = representation_digest(&url);
            if !seen.insert(representation.clone()) {
                return Err(HttpError::Redirect);
            }
            let previous = resume.as_ref().filter(|layout|
                !fresh && matches!(&layout.evidence, Evidence::Http{representation: r, ..} if *r == representation));
            let (channel, mut wire) = self.open(job, &url, epoch, job.attempt.spent()).await?;
            let block = self.config.block_size.get() as u64;
            // 探测范围不能跨过第一片的边界。
            let probe_end = block.min(piece::MIN_PIECE_SIZE);
            let (start, end, get) = if let Some(layout) = previous {
                let piece = layout
                    .pieces
                    .iter()
                    .find(|p| p.next < p.end)
                    .ok_or(Error::InvalidStore)?;
                let Evidence::Http { strong_etag, .. } = &layout.evidence else {
                    return Err(Error::InvalidStore.into());
                };
                let bounded = self.parallelism.get() > 1 || layout.pieces.len() > 1;
                (
                    piece.next,
                    piece.end,
                    Get::Range {
                        start: piece.next,
                        end: bounded.then_some(piece.end),
                        tag: Some(strong_etag),
                    },
                )
            } else if self.parallelism.get() > 1 && !fresh {
                (
                    0,
                    probe_end,
                    Get::Range {
                        start: 0,
                        end: Some(probe_end),
                        tag: None,
                    },
                )
            } else {
                (0, block, Get::Full)
            };
            // 头部到齐后归还临时窗口。重定向或 200 可能改变区间，也不能持有窗口等待正文名额。
            let started = Instant::now();
            let response = tokio::select! {
                biased;
                _=channel.cancelled()=>return Err(HttpError::Cancelled),
                res=async {
                    let admission = job.reserve(None, start..end.min(start.saturating_add(block))).await?;
                    wire.request(&url, get, &admission).await
                }=>res?,
            };
            crate::diagnostics::http(
                job.id,
                "response",
                response.status >= 400,
                format_args!(
                    "status={} offset={start} redirects={redirects} elapsed_ms={} ranged={}",
                    response.status,
                    started.elapsed().as_millis(),
                    !matches!(get, Get::Full)
                ),
            );
            match response.status {
                301 | 302 | 303 | 307 | 308 => {
                    if redirects >= self.config.max_redirects {
                        return Err(HttpError::Redirect);
                    }
                    let target = url
                        .join(response.location.as_deref().ok_or(HttpError::Redirect)?)
                        .map_err(|_| HttpError::Redirect)?;
                    let next = without_fragment(validate(target)?);
                    if url.scheme() == "https" && next.scheme() != "https" {
                        return Err(HttpError::Policy);
                    }
                    url = next;
                    redirects += 1;
                }
                416 if !matches!(get, Get::Full) => {
                    crate::diagnostics::http(
                        job.id,
                        "fallback",
                        true,
                        format_args!("reason=RangeRejected"),
                    );
                    // 只允许一次无条件重取，不能把拒绝区间直接当作下载完成。
                    fresh = true;
                    seen.remove(&representation);
                }
                206 if !matches!(get, Get::Full) => {
                    let (total, tag) = response.interval(start, Some(end))?;
                    if let Some(old) = previous
                        && (total != old.length()
                            || !matches!(&old.evidence,
                            Evidence::Http {strong_etag,..} if Some(strong_etag.as_str()) == tag))
                    {
                        return Err(HttpError::Range);
                    }
                    if let Some(tag) = tag {
                        let plan = ranges::Plan::new(self, job, &url, epoch, total, tag);
                        if let Some(lease) = plan
                            .run(
                                (channel, wire),
                                response.framing(),
                                previous,
                                end.min(total),
                            )
                            .await?
                        {
                            return Ok(lease);
                        }
                    }
                    let reason = if tag.is_none() {
                        "NoStrongEtag"
                    } else {
                        "RangeRejected"
                    };
                    crate::diagnostics::http(
                        job.id,
                        "fallback",
                        false,
                        format_args!("reason={reason}"),
                    );
                    // 无强验证器或后续区间被拒绝。先退掉整组请求，再无条件取完整表示。
                    fresh = true;
                    seen.remove(&representation);
                }
                206 => return Err(HttpError::Range),
                200 => {
                    if previous.is_some() {
                        crate::diagnostics::http(
                            job.id,
                            "fallback",
                            true,
                            format_args!("reason=FullResponse offset={start}"),
                        );
                    }
                    let body = response.body(representation)?;
                    return tokio::select! {
                        biased;
                        result=self.copy(job,&channel,&mut wire,body)=>result,
                        _=channel.cancelled()=>Err(HttpError::Cancelled),
                    };
                }
                _ => return Err(response.error()),
            }
        }
    }
}
