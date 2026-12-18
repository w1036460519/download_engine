//! 在 Tokio 阻塞线程中完成本地文件操作。

use std::{
    fs::{File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};

use super::{Download, DownloadError};

pub(super) type SharedFile = Arc<Mutex<File>>;

/// 在阻塞线程打开或创建目标文件，按需清空已有内容。
pub(super) async fn open_file(job: &Download, truncate: bool) -> Result<SharedFile, DownloadError> {
    let target = job.path.clone();
    let file = tokio::task::spawn_blocking(move || {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(truncate)
            .open(target)
    })
    .await?
    .inspect_err(|error| {
        tracing::error!(
            operation = "http_open", task = %crate::logging::task_tag(job.url.as_str()),
            truncate, io_kind = ?error.kind(), os_code = error.raw_os_error(), "打开下载文件失败"
        );
    })?;
    Ok(Arc::new(Mutex::new(file)))
}

/// 写入系统缓存后还要同步文件内容和元数据，成功后才能公布断点或完成状态。
pub(super) async fn sync_file(file: SharedFile) -> Result<(), DownloadError> {
    tokio::task::spawn_blocking(move || file.lock().expect("输出文件锁").sync_all()).await??;
    Ok(())
}

/// 各分片共用一个文件。锁住定位和整块写入两步，避免另一个分片移动文件指针。
/// 调用方等待写入完成后才读取下一块，磁盘变慢时不会无限积压正文。
pub(super) async fn write_at(
    file: &SharedFile,
    position: u64,
    chunk: impl AsRef<[u8]> + Send + 'static,
) -> Result<(), DownloadError> {
    let file = file.clone();
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        let mut f = file.lock().expect("输出文件锁");
        f.seek(SeekFrom::Start(position))?;
        f.write_all(chunk.as_ref())
    })
    .await??;
    Ok(())
}
