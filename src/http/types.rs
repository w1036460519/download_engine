//! 下载请求、元数据、续传记录与结果。

use std::{io, ops::Range, path::PathBuf};

use reqwest::{StatusCode, Url, header::HeaderValue};

/// 下载失败时返回的原因。
#[derive(Debug)]
pub enum DownloadError {
    Network(reqwest::Error),
    Disk(io::Error),
    InvalidResponse(&'static str),
    InvalidPath(String),
    HttpStatus(StatusCode),
    Worker(tokio::task::JoinError),
    UnexpectedEof,
    Checkpoint(String),
    /// 请求中断或被拒绝后，只有已同步且版本仍然可信的文件区间可以复用。
    Interrupted {
        source: Box<DownloadError>,
        checkpoint: Box<Checkpoint>,
    },
    Cancelled,
}

impl std::fmt::Display for DownloadError {
    /// 给调用方的错误描述可能包含原始地址，日志只记录下方的错误类别和错误码。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Network(e) => write!(f, "HTTP 请求失败: {e}"),
            Self::Disk(e) => write!(f, "文件操作失败: {e}"),
            Self::InvalidResponse(reason) => f.write_str(reason),
            Self::InvalidPath(reason) => f.write_str(reason),
            Self::HttpStatus(status) => write!(f, "HTTP 响应失败: {status}"),
            Self::Worker(e) => write!(f, "下载任务异常: {e}"),
            Self::UnexpectedEof => f.write_str("下载正文提前结束"),
            Self::Checkpoint(message) => write!(f, "断点保存失败：{message}"),
            Self::Interrupted { source, .. } => source.fmt(f),
            Self::Cancelled => f.write_str("下载已取消"),
        }
    }
}
impl DownloadError {
    /// 分片只能从已写入的位置重试。写盘失败、响应不合法或用户取消时立即退出。
    pub(super) fn retryable(&self) -> bool {
        matches!(self, Self::Network(_) | Self::UnexpectedEof)
            || matches!(self, Self::HttpStatus(s) if matches!(s.as_u16(), 429 | 500 | 502 | 503 | 504))
    }

    /// 即使服务器拒绝后续请求，已经校验过版本并同步到磁盘的区间仍可用于手动继续。
    pub(super) fn can_keep_ranges(&self) -> bool {
        matches!(
            self,
            Self::Network(_) | Self::UnexpectedEof | Self::HttpStatus(_)
        )
    }

    pub(crate) fn http_status(&self) -> Option<u16> {
        match self {
            Self::HttpStatus(s) => Some(s.as_u16()),
            Self::Interrupted { source, .. } => source.http_status(),
            _ => None,
        }
    }

    /// 在错误链仍有类型信息时分类。系统 DNS 和证书错误有时只提供底层描述。
    pub(crate) fn failure_kind(&self) -> &'static str {
        match self {
            Self::Interrupted { source, .. } => source.failure_kind(),
            Self::Network(e) if e.is_timeout() => "network_timeout",
            Self::Network(e) => {
                // 第一层可能带 URL，跳过它，避免把地址里的关键字误认成证书或 DNS 错误。
                let causes = super::protocol::network_causes(e)[1..]
                    .join(" ")
                    .to_lowercase();
                if [
                    "dns error",
                    "os error 11001",
                    "failed to lookup address",
                    "could not resolve host",
                ]
                .iter()
                .any(|s| causes.contains(s))
                {
                    "dns"
                } else if causes.contains("certificate") || causes.contains("证书") {
                    "tls"
                } else if e.is_connect() {
                    "connection"
                } else {
                    "network"
                }
            }
            Self::Disk(e) => match e.kind() {
                io::ErrorKind::StorageFull => "disk_full",
                io::ErrorKind::PermissionDenied => "permission",
                _ => "disk_io",
            },
            _ => self.log_kind(),
        }
    }

    pub fn checkpoint(&self) -> Option<&Checkpoint> {
        match self {
            Self::Interrupted { checkpoint, .. } => Some(checkpoint),
            _ => None,
        }
    }

    /// 断点只是恢复信息，排查中断时仍需知道是哪一类请求错误。
    pub(crate) fn log_kind(&self) -> &'static str {
        match self {
            Self::Network(_) => "network",
            Self::Disk(_) => "disk",
            Self::InvalidResponse(_) => "invalid_response",
            Self::InvalidPath(_) => "invalid_path",
            Self::HttpStatus(_) => "http_status",
            Self::Worker(_) => "worker",
            Self::UnexpectedEof => "unexpected_eof",
            Self::Checkpoint(_) => "checkpoint",
            Self::Interrupted { source, .. } => source.log_kind(),
            Self::Cancelled => "cancelled",
        }
    }

    /// 仅用于任务详情。错误链可能含请求地址，不直接写入日志。
    pub(crate) fn diagnostic(&self) -> String {
        match self {
            Self::Network(error) => format!(
                "HTTP 请求失败: {}",
                super::protocol::network_causes(error).join(" -> ")
            ),
            Self::Interrupted { source, .. } => source.diagnostic(),
            _ => self.to_string(),
        }
    }
}

impl std::error::Error for DownloadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Interrupted { source, .. } => Some(source),
            Self::Network(error) => Some(error),
            Self::Disk(error) => Some(error),
            Self::Worker(error) => Some(error),
            _ => None,
        }
    }
}
impl From<reqwest::Error> for DownloadError {
    /// 把请求或读取响应时的错误转换为下载网络错误。
    fn from(e: reqwest::Error) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for DownloadError {
    /// 把本地文件 I/O 错误转换为下载错误。
    fn from(e: io::Error) -> Self {
        Self::Disk(e)
    }
}
impl From<tokio::task::JoinError> for DownloadError {
    /// 把 Tokio 工作任务的执行失败转换为下载错误。
    fn from(e: tokio::task::JoinError) -> Self {
        Self::Worker(e)
    }
}

/// 探测得到的响应信息。文件大小未知时为 None。
#[derive(Clone, Debug)]
pub struct Metadata {
    /// 文件名优先取响应头，其次取重定向后的 URL。
    pub file_name: String,
    /// 原始正文的字节数，未知长度仍可顺序下载。
    pub size: Option<u64>,
    /// 探测确认支持按字节请求。分片下载还需要强 ETag，防止合并不同版本。
    pub supports_range: bool,
    /// 重定向后的最终地址仅用于解析响应，任务标识仍用原地址。
    pub effective_url: Url,
    pub content_disposition: Option<HeaderValue>,
    pub(super) etag: Option<HeaderValue>,
}

/// 仅记录已同步的字节。续传时必须传回给原目标文件。
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Checkpoint {
    pub(crate) path: PathBuf,
    pub(crate) url: String,
    /// 原样保存强 ETag，重新请求时连同文件大小一起核对。
    pub(crate) etag: Vec<u8>,
    pub(crate) size: u64,
    /// 按起点排序的已同步区间 [start, end)。区间之间的空缺下次仍需下载。
    pub(crate) ranges: Vec<Range<u64>>,
}

/// 一次下载运行的正常退出结果。
#[derive(Debug)]
pub enum Outcome {
    Completed {
        bytes: u64,
    },
    /// 顺序下载暂停时没有可复用的分片记录。
    Paused {
        checkpoint: Option<Checkpoint>,
    },
}

/// 调用方指定的下载地址、目标文件和上一次暂停的续传记录。
#[derive(Clone, Debug)]
pub struct Download {
    pub url: Url,
    pub path: PathBuf,
    pub checkpoint: Option<Checkpoint>,
}
