//! 文件系统返回错误的第一现场。只输出受控字段，不附加路径、URL 或异常原文。
use crate::{Error, TaskId};
use serde::Serialize;
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    hash::{BuildHasher, RandomState},
    io::{self, ErrorKind, Write},
    path::Path,
    sync::{Arc, Mutex, OnceLock},
};

thread_local! {
    static BT_SAVE: Cell<bool> = const { Cell::new(false) };
    static TASK: Cell<Option<i64>> = const { Cell::new(None) };
    static LOG: RefCell<Option<StorageLog>> = const { RefCell::new(None) };
}

/// 仅包围同步磁盘作业，退出或展开栈后不向下一个任务泄漏上下文。
pub(crate) fn with_task<T>(id: TaskId, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<i64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TASK.set(self.0);
        }
    }
    let _scope = Restore(TASK.replace(Some(id.1)));
    f()
}

/// 进程内的文件代号只用于关联本次运行的失败操作，重启后重置。
#[derive(Debug, Serialize)]
pub struct StorageEvent {
    op: &'static str,
    kind: String,
    code: Option<i32>,
    task: Option<i64>,
    file: Option<String>,
    offset: Option<u64>,
    bytes: Option<u64>,
    fallback: bool,
}

/// 每个原生运行时独立收集最近的故障。宿主不消费日志时内存也有上限。
#[derive(Clone, Default)]
pub struct StorageLog(Arc<Mutex<VecDeque<StorageEvent>>>);

impl StorageLog {
    pub fn attach_worker(&self) {
        LOG.with(|s| s.replace(Some(self.clone())));
    }

    pub fn drain(&self) -> Vec<StorageEvent> {
        self.0
            .lock()
            .map(|mut q| q.drain(..).collect())
            .unwrap_or_default()
    }
}

impl StorageEvent {
    fn emit(self) {
        let line = serde_json::to_string(&self);
        let sink = LOG.try_with(|log| log.borrow().clone()).ok().flatten();
        if let Some(sink) = sink
            && let Ok(mut q) = sink.0.lock()
        {
            // 同一任务可能在不支持稀疏文件的卷上一次创建数千个输出。
            if q.iter().any(|e| {
                e.op == self.op
                    && e.task == self.task
                    && e.code == self.code
                    && e.kind == self.kind
                    && e.fallback == self.fallback
                    && (self.fallback
                        || (e.file == self.file
                            && e.offset == self.offset
                            && e.bytes == self.bytes))
            }) {
                return;
            }
            if q.len() == 32 {
                q.pop_front();
            }
            q.push_back(self);
        }
        // 宿主可能重定向或关闭标准错误流，输出时不持有队列锁。
        if let Ok(line) = line
            && !crate::diagnostics::storage(&line)
        {
            let _ = writeln!(io::stderr().lock(), "[storage] {line}");
        }
    }
}

pub(super) fn report(
    op: &'static str,
    path: &Path,
    err: &io::Error,
    span: Option<(u64, u64)>,
    fallback: bool,
) {
    static KEY: OnceLock<RandomState> = OnceLock::new();
    let file = KEY.get_or_init(RandomState::new).hash_one(path);
    let kind = err.kind();
    // Windows 分别有 ERROR_HANDLE_DISK_FULL 和 ERROR_DISK_FULL。
    #[cfg(windows)]
    let kind = match err.raw_os_error() {
        Some(39 | 112) => ErrorKind::StorageFull,
        _ => kind,
    };
    StorageEvent {
        op,
        kind: format!("{kind:?}"),
        code: err.raw_os_error(),
        task: TASK.get(),
        file: Some(format!("{file:016x}")),
        offset: span.map(|s| s.0),
        bytes: span.map(|s| s.1),
        fallback,
    }
    .emit();
}

pub(super) fn fallback(op: &'static str, path: &Path, err: &io::Error) {
    report(op, path, err, None, true);
}

pub(super) fn sqlite(error: &rusqlite::ffi::Error) {
    StorageEvent {
        op: "sqlite",
        kind: format!("{:?}", error.code),
        code: Some(error.extended_code),
        task: TASK.get(),
        file: None,
        offset: None,
        bytes: None,
        fallback: false,
    }
    .emit();
}

/// BT 写块和整片校验可重试临时磁盘错误；其他调用保留原有错误码。
pub(crate) fn bt_save<T>(f: impl FnOnce() -> T) -> T {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            BT_SAVE.set(self.0)
        }
    }
    let _reset = Reset(BT_SAVE.replace(true));
    f()
}
fn storage_error(kind: ErrorKind) -> Error {
    if BT_SAVE.get() {
        match kind {
            ErrorKind::WouldBlock | ErrorKind::Interrupted | ErrorKind::ResourceBusy => {
                return Error::Busy;
            }
            ErrorKind::TimedOut => return Error::TimedOut,
            _ => {}
        }
    }
    Error::Storage
}

/// 在错误映射到内核公共错误码前保留操作、系统错误码和失败的请求范围。
pub trait StorageResult<T> {
    fn storage(self, op: &'static str, path: &Path) -> Result<T, Error>;
    fn storage_at(self, op: &'static str, path: &Path, offset: u64, len: u64) -> Result<T, Error>;
}

impl<T> StorageResult<T> for io::Result<T> {
    fn storage(self, op: &'static str, path: &Path) -> Result<T, Error> {
        self.map_err(|e| {
            report(op, path, &e, None, false);
            storage_error(e.kind())
        })
    }

    fn storage_at(self, op: &'static str, path: &Path, offset: u64, len: u64) -> Result<T, Error> {
        self.map_err(|e| {
            report(op, path, &e, Some((offset, len)), false);
            if e.kind() == ErrorKind::UnexpectedEof {
                Error::FileChanged
            } else {
                storage_error(e.kind())
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_fallback_is_coalesced_per_task_and_runtime() {
        let first = StorageLog::default();
        let second = StorageLog::default();
        let error = io::Error::from(ErrorKind::Unsupported);
        first.attach_worker();
        for id in [1, 2] {
            with_task(TaskId(1, id), || {
                for file in ["first", "second"] {
                    fallback("set_sparse", Path::new(file), &error);
                }
            });
        }
        second.attach_worker();
        fallback("set_sparse", Path::new("first"), &error);
        assert_eq!(first.drain().len(), 2);
        let events = second.drain();
        assert_eq!(events.len(), 1);
        assert!(events[0].task.is_none());
    }

    #[test]
    fn full_disk_and_access_denied_keep_the_failure_code_without_leaking_paths() {
        let log = StorageLog::default();
        log.attach_worker();
        let path = Path::new("sensitive-directory/private-filename");
        #[cfg(windows)]
        let codes = [112, 5];
        #[cfg(unix)]
        let codes = [libc::ENOSPC, libc::EACCES];
        for code in codes {
            let result = with_task(TaskId(11, 22), || {
                Err::<(), _>(io::Error::from_raw_os_error(code))
                    .storage_at("write", path, 4096, 512)
            });
            assert_eq!(result, Err(Error::Storage));
        }
        let err = io::Error::other("unsafe-error-body");
        assert_eq!(
            Err::<(), _>(err).storage("open_read", path),
            Err(Error::Storage)
        );
        let events = log.drain();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].code, Some(codes[0]));
        assert_eq!(events[0].kind, "StorageFull");
        assert_eq!(events[0].task, Some(22));
        assert_eq!(events[0].offset, Some(4096));
        assert_eq!(events[0].bytes, Some(512));
        assert!(!events[0].fallback);
        assert_eq!(events[1].kind, "PermissionDenied");
        assert_eq!(events[0].file, events[1].file);
        assert_eq!(events[2].task, None);
        let json = serde_json::to_string(&events).unwrap();
        for secret in [
            "sensitive-directory",
            "private-filename",
            "unsafe-error-body",
        ] {
            assert!(!json.contains(secret));
        }
        assert!(log.drain().is_empty());
    }

    #[test]
    fn sqlite_failure_and_file_errors_use_separate_codes() {
        let log = StorageLog::default();
        log.attach_worker();
        let err = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
            Some("private path".into()),
        );
        assert_eq!(Error::from(err), Error::Storage);
        let events = log.drain();
        assert_eq!(events[0].op, "sqlite");
        assert_eq!(events[0].kind, "DiskFull");
        assert_eq!(events[0].code, Some(rusqlite::ffi::SQLITE_FULL));
    }
}

#[test]
fn temporary_bt_errors_are_scoped_to_the_save_job() {
    assert_eq!(
        bt_save(|| storage_error(ErrorKind::WouldBlock)),
        Error::Busy
    );
    assert_eq!(
        bt_save(|| storage_error(ErrorKind::TimedOut)),
        Error::TimedOut
    );
    assert_eq!(
        bt_save(|| storage_error(ErrorKind::StorageFull)),
        Error::Storage
    );
    assert_eq!(
        bt_save(|| storage_error(ErrorKind::PermissionDenied)),
        Error::Storage
    );
    assert_eq!(storage_error(ErrorKind::WouldBlock), Error::Storage);
}
