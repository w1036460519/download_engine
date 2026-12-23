//! 活跃下载名额持有写句柄。只有存储层可以定位和写入，Peer 不会拿到文件或独立游标。
use super::{Error, File, OwnedFile, Seek, SeekFrom, StorageResult};
use std::{collections::VecDeque, path::PathBuf};

#[derive(Default)]
pub(crate) struct TaskWriters {
    recent: VecDeque<(PathBuf, File)>,
}

// 普通文件和跨文件片共用上限，避免大种子按文件数长期占用描述符。
const LIMIT: usize = 8;

impl OwnedFile {
    pub(super) fn with_writer(
        &self,
        writers: &mut TaskWriters,
        offset: u64,
        write: impl FnOnce(&mut File) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.with_prepared_writer(writers, offset, |_| Ok(()), write)
    }

    /// 只在真正打开文件时执行初始化。缓存命中后按偏移写入，失败的句柄不再复用。
    pub(super) fn with_prepared_writer(
        &self,
        writers: &mut TaskWriters,
        offset: u64,
        prepare: impl FnOnce(&File) -> Result<(), Error>,
        write: impl FnOnce(&mut File) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let open = || {
            let file = self.open_at(offset, true)?;
            prepare(&file)?;
            Ok::<_, Error>(file)
        };
        let recent = &mut writers.recent;
        let mut entry = match recent.iter().position(|(path, _)| *path == self.path) {
            Some(index) => {
                let (path, mut file) = recent.remove(index).unwrap();
                file.seek(SeekFrom::Start(offset))
                    .storage_at("seek", &path, offset, 0)?;
                (path, file)
            }
            None => {
                if recent.len() == LIMIT {
                    recent.pop_back();
                }
                (self.path.clone(), open()?)
            }
        };
        write(&mut entry.1)?;
        recent.push_front(entry);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::Write};

    fn target(dir: &tempfile::TempDir, index: usize) -> OwnedFile {
        let path = dir.path().canonicalize().unwrap().join(index.to_string());
        File::create(&path).unwrap();
        OwnedFile { path }
    }

    fn write(writers: &mut TaskWriters, target: &OwnedFile, offset: u64, data: &[u8]) {
        target
            .with_writer(writers, offset, |file| {
                file.write_all(data).unwrap();
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn out_of_order_writes_reuse_the_same_open_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = target(&dir, 0);
        let mut writers = TaskWriters::default();
        write(&mut writers, &file, 4, b"ef");
        // 复制的句柄共享游标。即使系统复用描述符编号，重新打开也不会改变这个游标。
        let mut cursor = writers.recent[0].1.try_clone().unwrap();
        write(&mut writers, &file, 0, b"a");
        assert_eq!(cursor.stream_position().unwrap(), 1);
        write(&mut writers, &file, 1, b"bcd");
        assert_eq!(writers.recent.len(), 1);
        assert_eq!(fs::read(&file.path).unwrap(), b"abcdef");
    }

    #[test]
    fn limit_evicts_the_least_recently_used_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut writers = TaskWriters::default();
        let files: Vec<_> = (0..=LIMIT).map(|i| target(&dir, i)).collect();
        for file in &files[..LIMIT] {
            write(&mut writers, file, 0, b"a");
        }
        write(&mut writers, &files[0], 1, b"b");
        write(&mut writers, &files[LIMIT], 0, b"c");
        assert_eq!(writers.recent.len(), LIMIT);
        let cached = |i: usize| {
            writers
                .recent
                .iter()
                .any(|(path, _)| *path == files[i].path)
        };
        assert!(cached(0) && !cached(1) && cached(LIMIT));
    }

    #[test]
    fn prepare_runs_only_when_opening_and_failed_writes_discard_the_handle() {
        let dir = tempfile::tempdir().unwrap();
        let file = target(&dir, 0);
        let mut writers = TaskWriters::default();
        write(&mut writers, &file, 0, b"abc");
        let result = file.with_prepared_writer(
            &mut writers,
            1,
            |_| panic!("缓存命中时不执行打开检查"),
            |_| Err(Error::Storage),
        );
        assert_eq!(result, Err(Error::Storage));
        assert!(writers.recent.is_empty());
        let result = file.with_prepared_writer(
            &mut writers,
            1,
            |_| Err(Error::FileChanged),
            |_| panic!("打开检查失败时不能写入"),
        );
        assert_eq!(result, Err(Error::FileChanged));
        assert!(writers.recent.is_empty());
        assert_eq!(fs::read(&file.path).unwrap(), b"abc");
    }
}
