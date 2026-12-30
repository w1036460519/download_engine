//! 每个原生运行时独立写入。下载线程只尝试入队，磁盘阻塞时允许丢弃诊断。
use std::{
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        mpsc::{self, RecvTimeoutError, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::{Handle, Id};

const DAY: u64 = 86_400;
const MAX_FILE: u64 = 5 * 1024 * 1024;
const MAX_TOTAL: u64 = 4 * MAX_FILE;
const FLUSH: Duration = Duration::from_secs(1);
struct Line {
    at: SystemTime,
    body: String,
}
static OUTPUTS: Mutex<Vec<(Id, SyncSender<Line>)>> = Mutex::new(Vec::new());

pub struct FileLog {
    id: Id,
    worker: Option<JoinHandle<()>>,
}
impl FileLog {
    /// 宿主完成任务库初始化后调用。日志不可用时不影响下载。
    pub fn open(root: &Path) -> Option<Self> {
        let id = Handle::try_current().ok()?.id();
        let mut outputs = OUTPUTS.lock().ok()?;
        if outputs.iter().any(|(key, _)| *key == id) {
            return None;
        }
        let (tx, rx) = mpsc::sync_channel(512);
        let root = root.to_owned();
        let worker = thread::Builder::new()
            .name("kernel-log".into())
            .spawn(move || {
                let dir = root.join("application").join("rust-logs");
                if dir.parent().and_then(|p| p.canonicalize().ok()).as_deref() != dir.parent() {
                    return;
                }
                if fs::create_dir(&dir).is_err() && !dir.is_dir() {
                    return;
                }
                if dir.canonicalize().ok().as_ref() != Some(&dir) {
                    return;
                }
                let mut files = Files::new(dir);
                let mut last_flush = Instant::now();
                let mut dirty = false;
                let mut retry = None;
                loop {
                    let wait = if dirty {
                        FLUSH.saturating_sub(last_flush.elapsed())
                    } else {
                        Duration::from_secs(3600)
                    };
                    match rx.recv_timeout(wait) {
                        Ok(line) => {
                            if retry.is_some_and(|at| Instant::now() < at) {
                                continue;
                            }
                            if files.write(line).is_err() {
                                files.current = None;
                                retry = Some(Instant::now() + Duration::from_secs(60));
                                continue;
                            }
                            dirty = true;
                        }
                        Err(RecvTimeoutError::Disconnected) => break,
                        Err(RecvTimeoutError::Timeout) if !dirty => {
                            let _ = files.expire(seconds(SystemTime::now()), 0);
                            continue;
                        }
                        Err(RecvTimeoutError::Timeout) => {}
                    }
                    if last_flush.elapsed() >= FLUSH {
                        if files.flush().is_err() {
                            files.current = None;
                            retry = Some(Instant::now() + Duration::from_secs(60));
                        }
                        dirty = false;
                        last_flush = Instant::now();
                    }
                }
                let _ = files.flush();
            })
            .ok()?;
        outputs.push((id, tx));
        drop(outputs);
        send(format_args!("INFO kernel session_start"));
        Some(Self {
            id,
            worker: Some(worker),
        })
    }
}
impl Drop for FileLog {
    fn drop(&mut self) {
        let mut outputs = OUTPUTS.lock().unwrap_or_else(|e| e.into_inner());
        outputs.retain(|(id, _)| *id != self.id);
        drop(outputs);
        if let Some(thread) = self.worker.take() {
            let _ = thread.join();
        }
    }
}

pub(super) fn send(args: std::fmt::Arguments<'_>) -> bool {
    let Ok(handle) = Handle::try_current() else {
        return false;
    };
    let Ok(outputs) = OUTPUTS.lock() else {
        return false;
    };
    let Some((_, tx)) = outputs.iter().find(|(id, _)| *id == handle.id()) else {
        return false;
    };
    let _ = tx.try_send(Line {
        at: SystemTime::now(),
        body: args.to_string(),
    });
    true
}

fn seconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}
struct Files {
    dir: PathBuf,
    current: Option<BufWriter<File>>,
    day: u64,
    size: u64,
}
impl Files {
    fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            current: None,
            day: 0,
            size: 0,
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some(file) = &mut self.current {
            file.flush()?;
        }
        Ok(())
    }
    // 只管理本模块生成的普通文件，不跟随符号链接，也不追加到已有文件。
    fn expire(&mut self, now: u64, reserve: u64) -> io::Result<()> {
        if self.current.is_some() && self.day != now / DAY {
            self.flush()?;
            self.current = None;
        }
        let mut entries = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let e = entry?;
            if !e.file_type()?.is_file() {
                continue;
            }
            let name = e.file_name();
            let Some((stamp, seq)) = name
                .to_str()
                .and_then(|n| n.strip_prefix("kernel-"))
                .and_then(|n| n.strip_suffix(".log"))
                .and_then(|n| n.split_once('-'))
            else {
                continue;
            };
            if stamp.len() != 10
                || !stamp.bytes().all(|c| c.is_ascii_digit())
                || seq.len() != 4
                || !seq.bytes().all(|c| c.is_ascii_digit())
            {
                continue;
            }
            let Ok(at) = stamp.parse::<u64>() else {
                continue;
            };
            entries.push((at, e.path(), e.metadata()?.len()));
        }
        entries.sort_unstable();
        let mut used = reserve;
        for (at, path, len) in entries.into_iter().rev() {
            if now.saturating_sub(at) >= 3 * DAY || used.saturating_add(len) > MAX_TOTAL {
                fs::remove_file(path)?;
            } else {
                used += len;
            }
        }
        Ok(())
    }
    fn write(&mut self, line: Line) -> io::Result<()> {
        let now = seconds(line.at);
        let ms = line
            .at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_millis();
        let text = format!(
            "{}.{ms:03} UTC {}\n",
            httpdate::fmt_http_date(line.at).trim_end_matches(" GMT"),
            line.body
        );
        if text.len() as u64 > MAX_FILE {
            return Ok(());
        }
        if self.current.is_none()
            || self.size + text.len() as u64 > MAX_FILE
            || self.day != now / DAY
        {
            self.flush()?;
            self.current = None;
            self.expire(now, MAX_FILE)?;
            for serial in 0..10000 {
                let path = self.dir.join(format!("kernel-{now:010}-{serial:04}.log"));
                match File::create_new(path) {
                    Ok(file) => {
                        self.current = Some(BufWriter::new(file));
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(e),
                }
            }
            self.day = now / DAY;
            self.size = 0;
        }
        self.current
            .as_mut()
            .ok_or(io::ErrorKind::AlreadyExists)?
            .write_all(text.as_bytes())?;
        self.size += text.len() as u64;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_drains_only_selected_events() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        fs::create_dir(root.join("application")).unwrap();
        let writer = FileLog::open(&root).unwrap();
        let id = crate::TaskId(1, 42);
        tokio::spawn(async move {
            for _ in 0..3 {
                crate::diagnostics::bt(
                    id,
                    "bt_error",
                    true,
                    format_args!("reason=Peer(Io(ConnectionReset))"),
                );
                crate::diagnostics::bt(id, "piece_timeout", true, format_args!("conn=8 piece=12"));
            }
            crate::diagnostics::http(
                id,
                "http_retry",
                true,
                format_args!("status=503 retry_ms=1000"),
            );
            crate::diagnostics::ed2k(None, "server_failure", true, format_args!("reason=Timeout"));
            crate::diagnostics::bt(
                id,
                "peer_evicted",
                false,
                format_args!("conn=8 state=IdleEvicted"),
            );
            crate::diagnostics::bt(id, "verify_failed", true, format_args!("piece=2"));
        })
        .await
        .unwrap();
        tokio::task::spawn_blocking(|| assert!(crate::diagnostics::storage("disk_error")))
            .await
            .unwrap();
        drop(writer);
        let path = fs::read_dir(root.join("application/rust-logs"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let text = fs::read_to_string(path).unwrap();
        assert!(text.contains("INFO Bt task=42 op=peer_evicted"));
        assert!(text.contains("WARN Bt task=42 op=verify_failed"));
        assert!(text.contains("ERROR storage disk_error"));
        assert_eq!(
            text.matches("op=bt_error reason=Peer(Io(ConnectionReset))")
                .count(),
            3
        );
        assert_eq!(text.matches("op=piece_timeout conn=8 piece=12").count(), 3);
        assert!(text.contains("WARN Ed2k op=server_failure reason=Timeout"));
        assert!(text.contains("WARN Http task=42 op=http_retry status=503"));
    }

    #[test]
    fn rotates_and_expires_only_owned_logs() {
        let dir = tempfile::tempdir().unwrap();
        let mut f = Files::new(dir.path().to_owned());
        let now = 1_800_000_000;
        let foreign = dir.path().join("other.log");
        fs::write(&foreign, b"keep").unwrap();
        let line = |n| Line {
            at: UNIX_EPOCH + Duration::from_secs(n),
            body: "x".repeat(2048),
        };
        for _ in 0..11000 {
            f.write(line(now)).unwrap();
        }
        f.flush().unwrap();
        let paths = || {
            fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| *p != foreign)
                .collect::<Vec<_>>()
        };
        assert_eq!(paths().len(), 4);
        let sizes: Vec<_> = paths()
            .iter()
            .map(|p| p.metadata().unwrap().len())
            .collect();
        assert!(sizes.iter().all(|n| *n <= MAX_FILE));
        assert!(sizes.iter().sum::<u64>() <= MAX_TOTAL);
        f.write(line(now + DAY)).unwrap();
        f.expire(now + 3 * DAY, 0).unwrap();
        assert_eq!(paths().len(), 1);
        assert_eq!(fs::read(foreign).unwrap(), b"keep");
    }
}
