//! 普通文件按偏移写入，自然扩展。Unix 由挂载卷处理空洞，无需探测或预分配。
//! Windows 针对新建文件请求稀疏属性。不能仅凭卷类型推断当前句柄的能力。
use std::{fs::File, path::Path};

pub(super) fn prepare(file: &File, path: &Path) {
    #[cfg(windows)]
    try_enable(file, path, download_windows_sparse::enable);
    #[cfg(not(windows))]
    let _ = (file, path);
}

#[cfg(any(windows, test))]
fn try_enable(file: &File, path: &Path, enable: impl FnOnce(&File) -> std::io::Result<()>) {
    if let Err(error) = enable(file) {
        // 只降级可选的稀疏属性。后续写入、同步和内容校验仍必须成功。
        super::diagnostics::fallback("set_sparse", path, &error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageLog;
    use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};

    #[test]
    fn managed_file_extends_only_after_write_and_preserves_the_gap() {
        use crate::storage::layout::OwnedFile;
        const OFFSET: u64 = 16 * 1024 * 1024;
        let log = StorageLog::default();
        log.attach_worker();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("output");
        let owned = OwnedFile::create(path.clone()).unwrap();
        let mut writer = owned.open_at(OFFSET, true).unwrap();
        assert_eq!(writer.metadata().unwrap().len(), 0);
        writer.write_all(&[0x55; 4096]).unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let mut reader = owned.open_at(OFFSET - 4096, false).unwrap();
        let meta = reader.metadata().unwrap();
        assert_eq!(meta.len(), OFFSET + 4096);
        let mut sample = [1; 8192];
        reader.read_exact(&mut sample).unwrap();
        assert_eq!(&sample[..4096], &[0; 4096]);
        assert_eq!(&sample[4096..], &[0x55; 4096]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            // 分配量只作观测，普通卷允许实际分配整个区间。
            println!("length={} allocated={}", meta.len(), meta.blocks() * 512);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_SPARSE_FILE: u32 = 0x200;
            if meta.file_attributes() & FILE_ATTRIBUTE_SPARSE_FILE == 0 {
                let events = serde_json::to_value(log.drain()).unwrap();
                assert_eq!(events[0]["op"], "set_sparse");
                assert_eq!(events[0]["fallback"], true);
            }
        }
    }

    #[test]
    fn rejected_hint_keeps_the_same_handle_and_allows_out_of_order_writes() {
        for kind in [
            ErrorKind::Unsupported,
            ErrorKind::PermissionDenied,
            ErrorKind::InvalidInput,
        ] {
            let events = StorageLog::default();
            events.attach_worker();
            let mut f = tempfile::NamedTempFile::new().unwrap();
            let path = f.path().to_owned();
            try_enable(f.as_file(), &path, |_| Err(kind.into()));
            f.seek(SeekFrom::Start(4096)).unwrap();
            f.write_all(b"end").unwrap();
            f.rewind().unwrap();
            f.write_all(b"start").unwrap();
            f.as_file().sync_all().unwrap();
            let mut data = vec![];
            f.reopen().unwrap().read_to_end(&mut data).unwrap();
            assert_eq!(&data[..5], b"start");
            assert!(data[5..4096].iter().all(|b| *b == 0));
            assert_eq!(&data[4096..], b"end");
            let log = serde_json::to_value(events.drain()).unwrap();
            assert_eq!(log[0]["op"], "set_sparse");
            assert_eq!(log[0]["fallback"], true);
        }
    }

    #[test]
    fn successful_hint_needs_no_log_or_initial_allocation() {
        let log = StorageLog::default();
        log.attach_worker();
        let f = tempfile::NamedTempFile::new().unwrap();
        try_enable(f.as_file(), f.path(), |_| Ok(()));
        assert_eq!(f.as_file().metadata().unwrap().len(), 0);
        assert!(log.drain().is_empty());
    }
}
