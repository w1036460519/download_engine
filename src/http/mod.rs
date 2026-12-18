//! HTTP 下载引擎。调用方分配目标路径，并在上一轮结束后启动续传。

mod checkpoint;
use checkpoint::Cursor;
pub(crate) use checkpoint::Update as CheckpointUpdate;
pub(crate) mod parts;
mod protocol;
mod retry;

mod storage;
mod types;

use crate::config::{ProxyConfig, ProxyKind};
use reqwest::{
    Client, Response, StatusCode, Url,
    header::{self, HeaderValue},
};
use std::{
    cmp::min,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, task::JoinSet};
use tracing::instrument::WithSubscriber;

pub use tokio_util::sync::CancellationToken;
pub use types::{Checkpoint, Download, DownloadError, Metadata, Outcome};

use self::{
    protocol::{content_range, identity},
    storage::{SharedFile, open_file, sync_file, write_at},
};

/// 每个任务最多同时传输 10 个区间。断点把文件切出更多缺口时，其余请求等待名额。
const DEFAULT_PARTS: usize = 10;
/// 计算分片宽度时以 4 MiB 为下限，文件末尾或续传缺口可以更短。
const MIN_PART: u64 = 4 * 1024 * 1024;

/// 探测响应和请求名额一起交给下载阶段，200 响应可直接读正文。
pub(crate) struct Prepared {
    pub metadata: Metadata,
    /// 探测直接得到整份正文时保留响应，等待管理器分配文件名。
    response: Option<Response>,
    /// 持有响应期间一直占用请求名额，切换到分片下载前释放。
    permit: tokio::sync::OwnedSemaphorePermit,
}

enum RangeResult {
    Finished(Outcome),
    RestartSequential,
}
enum PartResult {
    Written,
    RestartSequential,
}

/// 克隆引擎会共享客户端、并发额度和令牌桶。
#[derive(Clone)]
pub struct HttpEngine {
    client: Client,
    /// 添加任务前的链接探测在调度器外运行。切换代理时也要停止旧客户端发出的探测。
    previews: CancellationToken,
    /// 探测、顺序下载和各分片共用一组名额，限制所有任务同时发出的请求数。
    requests: Arc<Semaphore>,
    bucket: Arc<Mutex<Bucket>>,
    /// 下面几项仅绑定到本次下载。进度用于展示，恢复位置以同步后的断点为准。
    parts: Option<parts::Parts>,
    checkpoints: Option<tokio::sync::mpsc::Sender<CheckpointUpdate>>,
    written: Option<Arc<AtomicU64>>,
    /// 每个分片的额外尝试次数，不包含首次请求。
    retries: u32,
}

// 余额允许为负，已经收到的正文会计入欠额。
struct Bucket {
    rate: u64,        // 字节每秒，0 表示不限速。
    balance: f64,     // 所有 HTTP 任务共用的可用字节数。
    updated: Instant, // 上一次补充令牌的时刻。
}

impl Bucket {
    /// 按经过的时间补充令牌，并把可积累的令牌限制在桶容量以内。
    fn refill(&mut self) {
        let elapsed = self.updated.elapsed().as_secs_f64();
        self.updated = Instant::now();
        self.balance =
            (self.balance + elapsed * self.rate as f64).min((self.rate as f64 / 5.0).max(16_384.0));
    }
}

impl HttpEngine {
    /// 下载停止后清理目标文件，允许文件已经不存在。
    pub(crate) fn delete_file(path: &std::path::Path) -> std::io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    pub(crate) fn build_client(proxy: Option<&ProxyConfig>) -> Result<Client, DownloadError> {
        // 使用随库发布的公共根证书，避免 Android 依赖宿主注入 JNI。
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let roots =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .expect("AWS-LC 支持默认 TLS 版本")
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut builder = Client::builder()
            .no_proxy()
            .tls_backend_preconfigured(tls)
            .connect_timeout(Duration::from_secs(60))
            .read_timeout(Duration::from_secs(120))
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                tracing::debug!(
                    operation = "http_redirect",
                    hop = attempt.previous().len(),
                    status = attempt.status().as_u16(),
                    "HTTP 重定向"
                );
                if attempt.previous().len() >= 10
                    || !matches!(attempt.url().scheme(), "http" | "https")
                {
                    attempt.error("HTTP 重定向超出限制")
                } else {
                    attempt.follow()
                }
            }));
        if let Some(proxy) = proxy {
            // HTTPS 通过 HTTP CONNECT 隧道，SOCKS5 由代理解析目标域名。
            let scheme = match proxy.kind {
                ProxyKind::Http => "http",
                ProxyKind::Socks5 => "socks5h",
            };
            let host = if proxy.host.contains(':') {
                format!("[{}]", proxy.host)
            } else {
                proxy.host.clone()
            };
            let mut route = reqwest::Proxy::all(format!("{scheme}://{host}:{}", proxy.port))?;
            if !proxy.username.is_empty() {
                // reqwest 把认证信息暂存到 URL。保留密码里原样输入的 %xx。
                route = route.basic_auth(
                    &proxy.username.replace('%', "%25"),
                    &proxy.password.replace('%', "%25"),
                );
            }
            builder = builder.proxy(route);
        }
        Ok(builder.build()?)
    }

    /// 任务名额由调度器统一管理，这里仅限制并发请求数。
    pub fn new(max_requests: usize) -> Result<Self, DownloadError> {
        Self::with_proxy(max_requests, None)
    }

    pub(crate) fn with_proxy(
        max_requests: usize,
        proxy: Option<&ProxyConfig>,
    ) -> Result<Self, DownloadError> {
        Ok(Self {
            client: Self::build_client(proxy)?,
            previews: CancellationToken::new(),
            parts: None,
            checkpoints: None,
            written: None,
            retries: 2,

            requests: Arc::new(Semaphore::new(
                max_requests.clamp(1, Semaphore::MAX_PERMITS),
            )),
            bucket: Arc::new(Mutex::new(Bucket {
                rate: 0,
                balance: 0.0,
                updated: Instant::now(),
            })),
        })
    }

    /// 旧连接池里的连接不能复用，下载名额和限速预算保持不变。
    pub(crate) fn replace_client(&mut self, client: Client) {
        self.previews.cancel();
        self.previews = CancellationToken::new();
        self.client = client;
    }

    /// 以字节每秒设置所有 HTTP 分片的共享限速。零表示不限速。
    pub fn set_rate(&self, bytes_per_second: u64) {
        let mut bucket = self.bucket.lock().expect("令牌桶锁");
        bucket.refill();
        if bucket.rate == 0 || bytes_per_second == 0 {
            bucket.balance = 0.0;
        }
        bucket.rate = bytes_per_second;
    }

    /// 为已写入的数据扣减令牌，余额补平后才继续读取下一块。
    async fn throttle(
        &self,
        bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(), DownloadError> {
        let mut charge = bytes;
        loop {
            {
                // 只在扣减余额时持锁，等待补充令牌时允许其他任务操作同一个桶。
                let mut bucket = self.bucket.lock().expect("令牌桶锁");
                if bucket.rate == 0 {
                    return Ok(());
                }
                bucket.refill();
                bucket.balance -= charge as f64;
                // 同一块数据只扣一次，之后只补充令牌并检查余额。
                charge = 0;
                if bucket.balance >= 0.0 {
                    return Ok(());
                }
            }
            // 等待期间也响应暂停，低速下载时不用等余额补齐。
            tokio::select! {
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }

    /// 为单个任务绑定进度计数和重试次数，共用原引擎的请求额度和限速。
    pub(crate) fn tracking(
        &self,
        written: Arc<AtomicU64>,
        parts: parts::Parts,
        retries: u32,
        checkpoints: tokio::sync::mpsc::Sender<CheckpointUpdate>,
    ) -> Self {
        let mut engine = self.clone();
        engine.written = Some(written);
        engine.parts = Some(parts);
        engine.retries = retries;
        engine.checkpoints = Some(checkpoints);
        engine
    }

    /// 重置当前任务的已写入字节数，续传时以已有分片的字节数为起点。
    fn set_written(&self, bytes: u64) {
        if let Some(written) = &self.written {
            written.store(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) async fn prepare(
        &self,
        url: Url,
        cancel: &CancellationToken,
    ) -> Result<Prepared, DownloadError> {
        let started = Instant::now();
        let (metadata, response, permit) = self.inspect(url.clone(), cancel).await.inspect_err(
            |error| {
                if !matches!(error, DownloadError::Cancelled) {
                    tracing::warn!(
                        operation = "http_probe", task = %crate::logging::task_tag(url.as_str()),
                        cause = error.log_kind(),
                        status = error.http_status(),
                        elapsed_ms = started.elapsed().as_millis() as u64, "HTTP 探测失败"
                    );
                }
            },
        )?;
        tracing::info!(
            operation = "http_probe", task = %crate::logging::task_tag(url.as_str()),
            size = metadata.size, supports_range = metadata.supports_range,
            strong_etag = metadata.etag.is_some(), redirected = metadata.effective_url != url,
            elapsed_ms = started.elapsed().as_millis() as u64, "HTTP 探测成功"
        );
        Ok(Prepared {
            metadata,
            response,
            permit,
        })
    }

    /// 同一路径的启动、暂停和删除由调用方串行化。
    pub async fn download(
        &self,
        job: Download,
        cancel: CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        // 只有探测期间尚未接触文件，可以原样返回上次断点。
        let prepared = match self.prepare(job.url.clone(), &cancel).await {
            Ok(prepared) => prepared,
            Err(DownloadError::Cancelled) => {
                return Ok(Outcome::Paused {
                    checkpoint: job.checkpoint,
                });
            }
            Err(error) => return Err(error),
        };
        self.transfer(job, cancel, prepared).await
    }

    /// 开始传输后只有分片作业能提供有效的新断点。
    pub(crate) async fn transfer(
        &self,
        job: Download,
        cancel: CancellationToken,
        prepared: Prepared,
    ) -> Result<Outcome, DownloadError> {
        let started = Instant::now();
        let tag = crate::logging::task_tag(job.url.as_str());
        let result = self.download_inner(job, &cancel, prepared).await;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match &result {
            Ok(Outcome::Completed { bytes }) => {
                tracing::info!(operation = "http_complete", task = %tag, bytes, elapsed_ms, "HTTP 文件已同步")
            }
            Ok(Outcome::Paused { checkpoint }) => {
                tracing::info!(
                    operation = "http_pause", task = %tag, elapsed_ms,
                    checkpoint_bytes = checkpoint.as_ref().map(Checkpoint::bytes), "HTTP 已暂停"
                )
            }
            Err(DownloadError::Cancelled) => {
                tracing::debug!(operation = "http_cancel", task = %tag, elapsed_ms, "HTTP 传输取消")
            }
            Err(error) => {
                tracing::error!(
                    operation = "http_transfer", task = %tag, elapsed_ms, cause = error.log_kind(),
                    status = error.http_status(),
                    checkpoint_bytes = error.checkpoint().map(Checkpoint::bytes), "HTTP 传输失败"
                )
            }
        }
        match result {
            Err(DownloadError::Cancelled) => Ok(Outcome::Paused { checkpoint: None }),
            result => result,
        }
    }

    async fn download_inner(
        &self,
        job: Download,
        cancel: &CancellationToken,
        prepared: Prepared,
    ) -> Result<Outcome, DownloadError> {
        let Prepared {
            metadata: meta,
            response,
            permit: probe_permit,
        } = prepared;
        // 各请求都要用同一个强 ETag 校验资源版本，否则只能顺序下载。
        if let (true, Some(size), Some(etag)) = (meta.supports_range, meta.size, meta.etag) {
            drop(probe_permit);
            let result = self.ranged(&job, size, etag, cancel).await?;
            if let RangeResult::Finished(outcome) = result {
                return Ok(outcome);
            }
            tracing::warn!(
                operation = "http_restart", task = %crate::logging::task_tag(job.url.as_str()),
                "分片校验未通过，清除旧断点后从头顺序下载"
            );
            let (response, _permit) = self.request_headers(job.url.clone(), None, cancel).await?;
            return self.sequential(&job, Some(response), cancel).await;
        }

        if job.checkpoint.is_some() {
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
        }
        tracing::info!(
            operation = "http_sequential", task = %crate::logging::task_tag(job.url.as_str()),
            size = meta.size, reuse_response = response.is_some(), discarded_checkpoint = job.checkpoint.is_some(),
            "开始顺序下载"
        );
        if let Some(response) = response {
            return self.sequential(&job, Some(response), cancel).await;
        }
        if meta.size == Some(0) {
            return self.sequential(&job, None, cancel).await;
        }
        drop(probe_permit);
        let (response, _permit) = self.request_headers(job.url.clone(), None, cancel).await?;
        self.sequential(&job, Some(response), cancel).await
    }

    /// 清空目标文件并顺序写入正文。空响应表示创建空文件，暂停时不生成续传记录。
    async fn sequential(
        &self,
        job: &Download,
        response: Option<Response>,
        cancel: &CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        if let Some(r) = &response {
            if r.status() != StatusCode::OK {
                return Err(DownloadError::HttpStatus(r.status()));
            }
            if !identity(r) {
                return Err(DownloadError::InvalidResponse("不支持压缩的下载正文"));
            }
        }
        if cancel.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        let file = open_file(job, true).await?;
        if let Some(parts) = &self.parts {
            parts.reset(0, []);
        }
        self.set_written(0);
        let expected = response.as_ref().and_then(Response::content_length);
        let cursor = Cursor::new(0, expected);
        let result = if let Some(response) = response {
            self.copy_body(&job.url, response, &file, &cursor, cancel)
                .await
        } else {
            Ok(())
        };
        let offset = cursor.position();
        sync_file(file).await.inspect_err(|error| {
            log_sync_error(job, "sequential", error);
        })?;
        match result {
            Err(DownloadError::Cancelled) if expected != Some(offset) => {
                Ok(Outcome::Paused { checkpoint: None })
            }
            Err(DownloadError::Cancelled) => Ok(Outcome::Completed { bytes: offset }),
            result => {
                result?;
                Ok(Outcome::Completed { bytes: offset })
            }
        }
    }

    /// 分片退出后统一同步文件，确保暂停返回的记录可以安全复用。
    async fn ranged(
        &self,
        job: &Download,
        size: u64,
        etag: HeaderValue,
        cancel: &CancellationToken,
    ) -> Result<RangeResult, DownloadError> {
        // 远端版本、目标文件、区间边界都必须匹配。否则复用旧字节会拼出损坏的文件。
        let checkpoint = job.checkpoint.as_ref().filter(|c| {
            c.path == job.path
                && c.url == job.url.as_str()
                && c.size == size
                && c.etag == etag.as_bytes()
                && c.ranges.iter().all(|r| r.start < r.end && r.end <= size)
                && c.ranges.windows(2).all(|pair| pair[0].end <= pair[1].start)
        });
        // 并发写入可能先写到文件末尾，文件长度只能排除无效断点，不能证明中间已写满。
        let completed = if let Some(c) = checkpoint {
            match tokio::fs::metadata(&job.path).await {
                Ok(file)
                    if file.is_file()
                        && file.len() <= size
                        && c.ranges.iter().all(|r| r.end <= file.len()) =>
                {
                    c.ranges.clone()
                }
                _ => Vec::new(),
            }
        } else {
            Vec::new()
        };
        if cancel.is_cancelled() {
            return Ok(RangeResult::Finished(Outcome::Paused {
                checkpoint: checkpoint.filter(|_| !completed.is_empty()).cloned(),
            }));
        }
        if job.checkpoint.is_some() && completed.is_empty() {
            tracing::warn!(
                operation = "http_checkpoint", task = %crate::logging::task_tag(job.url.as_str()),
                metadata_matches = checkpoint.is_some(), "无法复用断点，将重新下载"
            );
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
        }
        let file = open_file(job, completed.is_empty()).await?;
        if let Some(parts) = &self.parts {
            parts.reset(size, completed.iter().cloned());
        }
        let mut saved_bytes = completed.iter().map(|range| range.end - range.start).sum();
        self.set_written(saved_bytes);
        let missing = missing_ranges(size, &completed, DEFAULT_PARTS);
        tracing::info!(
            operation = "http_ranged", task = %crate::logging::task_tag(job.url.as_str()),
            size, pending_parts = missing.len(), completed_ranges = completed.len(),
            resumed_bytes = saved_bytes, retry_limit = self.retries, "开始分片下载"
        );
        let workers_cancel = cancel.child_token();
        let mut workers = JoinSet::new();
        let part_slots = Arc::new(Semaphore::new(DEFAULT_PARTS));
        let mut cursors = Vec::with_capacity(missing.len());
        for range in missing {
            let cursor = Arc::new(Cursor::new(range.start, Some(range.end)));
            cursors.push(cursor.clone());
            let (engine, url, etag, file, token) = (
                self.clone(),
                job.url.clone(),
                etag.clone(),
                file.clone(),
                workers_cancel.clone(),
            );
            let part_slots = part_slots.clone();
            workers.spawn(
                async move {
                    let _slot = permit(&part_slots, &token).await?;
                    engine
                        .fetch_range(url, size, etag, &file, &cursor, &token)
                        .await
                }
                .with_subscriber(crate::logging::dispatch()),
            );
        }

        let snapshot = || checkpoint::snapshot(job, size, etag.as_bytes(), &completed, &cursors);
        let mut timer = tokio::time::interval_at(
            tokio::time::Instant::now() + checkpoint::PERIOD,
            checkpoint::PERIOD,
        );
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // 复用断点采样，连续无进度只提醒一次，避免正常下载时每个分片都打日志。
        let mut observed_bytes = saved_bytes;
        let mut last_progress = Instant::now();
        let mut stalled = false;
        let mut failure = None;
        let mut fallback = false;
        // 即使某片失败也要等所有写入结束，才能交接文件或退回顺序下载。
        while !workers.is_empty() {
            let result = tokio::select! {
                joined = workers.join_next() => {
                    let Some(joined) = joined else { break };
                    joined.unwrap_or_else(|error| Err(error.into()))
                }
                _ = timer.tick(), if self.checkpoints.is_some() && !workers_cancel.is_cancelled() => {
                    // 先取快照再同步文件，避免把同步期间刚写入的数据计入本轮断点。
                    let current = snapshot();
                    let bytes = current.bytes();
                    if bytes > observed_bytes {
                        if stalled {
                            tracing::info!(
                                operation = "http_progress_resumed", task = %crate::logging::task_tag(job.url.as_str()),
                                bytes, size, "分片下载恢复写入"
                            );
                        }
                        observed_bytes = bytes;
                        last_progress = Instant::now();
                        stalled = false;
                    } else if !stalled && last_progress.elapsed() >= Duration::from_secs(30) {
                        tracing::warn!(
                            operation = "http_stalled", task = %crate::logging::task_tag(job.url.as_str()),
                            bytes, size, pending_parts = workers.len(), idle_secs = last_progress.elapsed().as_secs(),
                            "分片下载连续 30 秒未观察到新增写入"
                        );
                        stalled = true;
                    }
                    if bytes == saved_bytes { continue; }
                    if let Err(error) = sync_file(file.clone()).await {
                        log_sync_error(job, "checkpoint", &error);
                        failure = Some(error);
                        workers_cancel.cancel();
                    } else if let Some(sender) = &self.checkpoints
                        && sender.try_send(CheckpointUpdate::Save(current)).is_ok() {
                        // 队列满时保留旧值，下次定时器触发时还会尝试提交。
                        saved_bytes = bytes;
                    }
                    continue;
                }
            };
            match result {
                Ok(PartResult::Written) | Err(DownloadError::Cancelled) => {}
                Ok(PartResult::RestartSequential) => {
                    fallback = true;
                    workers_cancel.cancel();
                }
                Err(error) => {
                    // 写盘异常优先，不能让先到达的网络错误掩盖它。
                    if failure.is_none() || !error.can_keep_ranges() {
                        failure = Some(error);
                    }
                    workers_cancel.cancel();
                }
            }
        }
        // 一个分片发现版本或区间不匹配时，其他分片可能同时失败。
        // 在处理这些错误前撤销周期断点，避免旧区间留到下次手动继续。
        if fallback && !cancel.is_cancelled() {
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
        }
        sync_file(file).await.inspect_err(|error| {
            log_sync_error(job, "ranged", error);
        })?;
        let checkpoint = snapshot();
        if let Some(error) = failure {
            // 网络或 HTTP 错误不影响已经同步的字节。版本变化或写盘失败时不交出新断点。
            if !fallback && error.can_keep_ranges() && !checkpoint.ranges.is_empty() {
                return Err(DownloadError::Interrupted {
                    source: Box::new(error),
                    checkpoint: Box::new(checkpoint),
                });
            }
            return Err(error);
        }
        if !fallback && checkpoint.bytes() == size {
            return Ok(RangeResult::Finished(Outcome::Completed { bytes: size }));
        }
        if cancel.is_cancelled() {
            return Ok(RangeResult::Finished(Outcome::Paused {
                checkpoint: (!fallback).then_some(checkpoint),
            }));
        }
        Ok(RangeResult::RestartSequential)
    }

    /// 网络中断时重试当前分片。资源版本或范围不匹配时交由外层重下整个文件。
    async fn fetch_range(
        &self,
        url: Url,
        size: u64,
        etag: HeaderValue,
        file: &SharedFile,
        cursor: &Cursor,
        cancel: &CancellationToken,
    ) -> Result<PartResult, DownloadError> {
        let end = cursor.end.expect("分片有明确的结束偏移");
        for attempt in 0..=self.retries {
            let permit = permit(&self.requests, cancel).await?;
            let mut delay = Duration::ZERO;
            let range = cursor.position()..end;
            let response = self
                .send(url.clone(), Some(range.clone()), Some(etag.clone()), cancel)
                .await;
            let result = match response {
                Ok(response) => {
                    if matches!(
                        response.status(),
                        StatusCode::OK | StatusCode::RANGE_NOT_SATISFIABLE
                    ) {
                        tracing::warn!(
                            operation = "http_range_fallback", task = %crate::logging::task_tag(url.as_str()),
                            ?range, status = response.status().as_u16(), "服务器未按区间返回数据"
                        );
                        return Ok(PartResult::RestartSequential);
                    }
                    if response.status() != StatusCode::PARTIAL_CONTENT {
                        delay = retry::delay(&response, attempt);
                        Err(DownloadError::HttpStatus(response.status()))
                    } else {
                        let received = content_range(&response);
                        let etag_changed = response
                            .headers()
                            .get(header::ETAG)
                            .is_some_and(|v| *v != etag);
                        if received != Some((range.clone(), size)) || etag_changed {
                            tracing::warn!(
                                operation = "http_range_invalid", task = %crate::logging::task_tag(url.as_str()),
                                ?range, size, ?received, etag_changed, "分片范围或资源版本变化"
                            );
                            return Ok(PartResult::RestartSequential);
                        }
                        self.copy_body(&url, response, file, cursor, cancel).await
                    }
                }
                Err(error) => Err(error),
            };
            drop(permit);
            match result {
                Err(error) if attempt < self.retries && error.retryable() => {
                    tracing::warn!(
                        operation = "http_retry", task = %crate::logging::task_tag(url.as_str()),
                        start = cursor.position(), end, retry = attempt + 1,
                        limit = self.retries, cause = error.log_kind(), status = error.http_status(),
                        wait_ms = delay.as_millis(), "从首个未写入的字节重试分片"
                    );
                    if !delay.is_zero() {
                        retry::wait(delay, cancel).await?;
                    }
                }
                result => {
                    // 分片失败不代表任务失败。只记录重试的最终结果，普通分片不刷屏。
                    match &result {
                        Ok(()) if attempt > 0 => tracing::info!(
                            operation = "http_retry_recovered", task = %crate::logging::task_tag(url.as_str()),
                            end, retries = attempt, "重试后分片已完成"
                        ),
                        Err(error) if error.retryable() => tracing::warn!(
                            operation = "http_retry_exhausted", task = %crate::logging::task_tag(url.as_str()),
                            start = cursor.position(), end, retries = attempt,
                            status = error.http_status(), cause = error.log_kind(), "分片已用完自动重试次数"
                        ),
                        _ => {}
                    }
                    return result.map(|()| PartResult::Written);
                }
            }
        }
        unreachable!("循环必须返回结果")
    }

    /// 逐块读取并写入正文，更新已写入进度，再按共享速率等待。
    async fn copy_body(
        &self,
        url: &Url,
        mut response: Response,
        file: &SharedFile,
        cursor: &Cursor,
        cancel: &CancellationToken,
    ) -> Result<(), DownloadError> {
        let started = Instant::now();
        let first = cursor.position();
        let mut offset = first;
        let end = cursor.end;
        while end != Some(offset) {
            let chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                chunk = response.chunk() => chunk.inspect_err(|e| {
                    let range = format!("start={first}, offset={offset}, end_exclusive={end:?}");
                    protocol::log_network_error(e,"body",url,&range,started);
                })?,
            };
            let Some(chunk) = chunk else {
                return if end.is_none() {
                    Ok(())
                } else {
                    tracing::warn!(
                        operation = "http_body_short", task = %crate::logging::task_tag(url.as_str()),
                        first, offset, ?end, "下载正文提前结束"
                    );
                    Err(DownloadError::UnexpectedEof)
                };
            };
            let next = offset
                .checked_add(chunk.len() as u64)
                .filter(|n| end.is_none_or(|limit| *n <= limit))
                .ok_or_else(|| {
                    tracing::error!(
                        operation = "http_body_overflow", task = %crate::logging::task_tag(url.as_str()),
                        offset, bytes = chunk.len(), ?end, "正文超出指定区间"
                    );
                    DownloadError::InvalidResponse("下载正文超出指定区间")
                })?;
            let size = chunk.len();
            // 整块写入成功才推进游标。只收到网络数据时，不能更新进度或断点。
            write_at(file, offset, chunk).await.inspect_err(|error| {
                tracing::error!(
                    operation = "http_write", task = %crate::logging::task_tag(url.as_str()),
                    offset, size, ?end, cause = error.log_kind(),
                    os_code = match error { DownloadError::Disk(e) => e.raw_os_error(), _ => None },
                    "写入下载文件失败"
                );
            })?;
            if let Some(parts) = &self.parts {
                parts.record(offset..next);
            }
            offset = next;
            cursor.advance(next);
            if let Some(written) = &self.written {
                written.fetch_add(size as u64, Ordering::Relaxed);
            }
            self.throttle(size, cancel).await?;
        }
        Ok(())
    }
}

fn log_sync_error(job: &Download, stage: &str, error: &DownloadError) {
    tracing::error!(
        operation = "http_sync", task = %crate::logging::task_tag(job.url.as_str()),
        stage, cause = error.log_kind(),
        os_code = match error { DownloadError::Disk(e) => e.raw_os_error(), _ => None },
        "同步下载文件失败"
    );
}

/// 等待取得并发名额，取消优先于获取名额。
async fn permit<'a>(
    semaphore: &'a Semaphore,
    cancel: &CancellationToken,
) -> Result<tokio::sync::SemaphorePermit<'a>, DownloadError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DownloadError::Cancelled),
        permit = semaphore.acquire() => Ok(permit.expect("引擎信号量未关闭")),
    }
}

/// 跳过已同步的区间，把剩余缺口拆成独立请求。末尾的空区间让文件尾部也参与计算。
fn missing_ranges(size: u64, completed: &[Range<u64>], parts: usize) -> Vec<Range<u64>> {
    let chunk = size.div_ceil(parts as u64).max(MIN_PART);
    let mut missing = Vec::new();
    let mut offset = 0;
    for done in completed.iter().cloned().chain(std::iter::once(size..size)) {
        while offset < done.start {
            let end = min(offset.saturating_add(chunk), done.start);
            missing.push(offset..end);
            offset = end;
        }
        offset = offset.max(done.end);
    }
    missing
}
