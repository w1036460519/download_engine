//! Media IDs are (task namespace, sequence, original file index), never paths.
use crate::api::Service;
use axum::body::Bytes;
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use download_kernel::{TaskId, controller::Management};
use download_protocol::{OpenRead, ReadHeader};
use std::{io, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt},
};
use tokio_util::io::ReaderStream;
use tokio_util::io::StreamReader;

pub type Reader = Box<dyn AsyncRead + Unpin + Send>;
pub struct Media(pub ReadHeader, pub Option<Reader>);

// 由 HTTP 或 Iroh 消费方拉取。取消请求时等待和文件句柄随 reader 一起释放。
struct Growing {
    management: Management,
    task: TaskId,
    path: Arc<PathBuf>,
    file: Option<File>,
    position: u64,
    end: u64,
}
impl Growing {
    async fn next(mut self) -> io::Result<Option<(Bytes, Self)>> {
        if self.position >= self.end {
            return Ok(None);
        }
        let available = tokio::time::timeout(Duration::from_secs(25), async {
            let mut delay = 50;
            loop {
                let n = self
                    .management
                    .media_available(self.task, self.path.clone(), self.position)
                    .await
                    .map_err(|_| io::Error::other("media no longer available"))?;
                if n != 0 {
                    return Ok::<u64, io::Error>(n);
                }
                tokio::time::sleep(Duration::from_millis(delay)).await;
                delay = (delay * 2).min(500);
            }
        })
        .await??;
        if self.file.is_none() {
            let path = self.path.as_path();
            if !path.is_absolute() || tokio::fs::canonicalize(path).await? != path {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let mut file = File::open(path).await?;
            if !file.metadata().await?.is_file() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            file.seek(std::io::SeekFrom::Start(self.position)).await?;
            self.file = Some(file);
        }
        let count = available.min(self.end - self.position).min(128 * 1024) as usize;
        let mut bytes = vec![0; count];
        self.file.as_mut().unwrap().read_exact(&mut bytes).await?;
        self.position += count as u64;
        Ok(Some((Bytes::from(bytes), self)))
    }
}

fn range(s: &str, size: u64) -> Option<(u64, u64)> {
    if s.is_empty() {
        return Some((0, size));
    }
    let (lo, hi) = s.strip_prefix("bytes=")?.split_once('-')?;
    if size == 0 || !lo.bytes().chain(hi.bytes()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    if lo.is_empty() {
        let count = size.min(hi.parse().ok()?);
        return (count > 0).then_some((size - count, count));
    }
    let start = lo.parse::<u64>().ok()?;
    let end = if hi.is_empty() {
        size - 1
    } else {
        (size - 1).min(hi.parse().ok()?)
    };
    if start > end {
        return None;
    }
    Some((start, end - start + 1))
}
impl Media {
    pub fn error(status: u32) -> Self {
        Self(
            ReadHeader {
                status,
                ..Default::default()
            },
            None,
        )
    }
    pub async fn open(service: &Service, req: &OpenRead) -> Self {
        match tokio::time::timeout(Duration::from_secs(10), Self::load(service, req)).await {
            Ok(Some(media)) => media,
            Ok(None) => Self::error(404),
            Err(_) => Self::error(504),
        }
    }
    async fn load(service: &Service, req: &OpenRead) -> Option<Self> {
        let mut parts = req.file_id.split('.');
        let id: [i64; 2] = [parts.next()?.parse().ok()?, parts.next()?.parse().ok()?];
        let index = parts.next()?.parse::<i64>().ok()?;
        if parts.next().is_some() {
            return None;
        }
        let task = serde_json::from_value(serde_json::json!(id)).ok()?;
        // Range 必须使用真实总长。HTTP 尚未取得响应头时等待元数据，受外层超时限制。
        let row = loop {
            let row = service.media_row(task).await?;
            if index != -1
                || row["state"] == "Completed"
                || row["view"]["task"]["size"].as_u64()? > 0
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        let d = &row["display"];
        let (path, size, complete) = if let Some(ids) = d["file_ids"].as_array() {
            let i = ids.iter().position(|n| n.as_i64() == Some(index))?;
            let size = d["lengths"][i].as_u64()?;
            (
                PathBuf::from(d["outputs"][i].as_str()?),
                size,
                row["state"] == "Completed" || d["verified_bytes"][i].as_u64() == Some(size),
            )
        } else {
            if index != -1 {
                return None;
            }
            (
                PathBuf::from(d["path"].as_str()?).join(d["name"].as_str()?),
                row["view"]["task"]["size"].as_u64()?,
                row["state"] == "Completed",
            )
        };
        let mime = match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
            "mp4" => "video/mp4",
            "mp3" => "audio/mpeg",
            _ => return None,
        };
        let Some((offset, length)) = range(&req.range, size) else {
            let mut error = Self::error(416);
            error.0.size = size;
            return Some(error);
        };
        let reader: Option<Reader> = if !complete {
            if req.head {
                None
            } else {
                let state = Growing {
                    management: service.kernel.management(),
                    task,
                    path: Arc::new(path),
                    file: None,
                    position: offset,
                    end: offset + length,
                };
                let stream = futures_util::stream::try_unfold(state, Growing::next);
                Some(Box::new(StreamReader::new(Box::pin(stream))))
            }
        } else {
            if !path.is_absolute() || tokio::fs::canonicalize(&path).await.ok()? != path {
                return None;
            }
            let mut file = File::open(&path).await.ok()?;
            let meta = file.metadata().await.ok()?;
            if !meta.is_file() || meta.len() != size {
                return None;
            }
            file.seek(std::io::SeekFrom::Start(offset)).await.ok()?;
            if req.head {
                None
            } else {
                Some(Box::new(file.take(length)))
            }
        };
        Some(Self(
            ReadHeader {
                status: if req.range.is_empty() { 200 } else { 206 },
                size,
                offset,
                length,
                media_type: mime.into(),
            },
            reader,
        ))
    }
    pub fn response(self) -> Response {
        let Self(h, reader) = self;
        if h.status == 416 {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{}", h.size))],
            )
                .into_response();
        }
        if !matches!(h.status, 200 | 206) {
            return StatusCode::from_u16(h.status as u16)
                .unwrap_or(StatusCode::BAD_GATEWAY)
                .into_response();
        }
        if h.offset > h.size
            || h.length > h.size - h.offset
            || (h.status == 206 && h.length == 0)
            || !matches!(h.media_type.as_str(), "video/mp4" | "audio/mpeg")
        {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let mut res = Response::builder()
            .status(h.status as u16)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::CONTENT_TYPE, h.media_type)
            .header(header::CONTENT_LENGTH, h.length);
        if h.status == 206 {
            res = res.header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{}", h.offset, h.offset + h.length - 1, h.size),
            )
        }
        let body = reader
            .map(|r| {
                let chunks = ReaderStream::with_capacity(r.take(h.length), 64 * 1024);
                Body::from_stream(futures_util::stream::try_unfold(
                    chunks,
                    |mut stream| async move {
                        use futures_util::TryStreamExt;
                        let next = tokio::time::timeout(Duration::from_secs(30), stream.try_next())
                            .await
                            .map_err(std::io::Error::from)??;
                        Ok::<_, std::io::Error>(next.map(|chunk| (chunk, stream)))
                    },
                ))
            })
            .unwrap_or_default();
        res.body(body).unwrap()
    }
}
#[test]
fn byte_ranges() {
    assert_eq!(range("bytes=0-0", 7), Some((0, 1)));
    assert_eq!(range("bytes=5-20", 7), Some((5, 2)));
    assert_eq!(range("bytes=-3", 7), Some((4, 3)));
    assert_eq!(range("bytes=7-", 7), None);
    assert_eq!(range("bytes=0-1,4-6", 7), None);
    assert_eq!(range("bytes=0-", 0), None);
}
