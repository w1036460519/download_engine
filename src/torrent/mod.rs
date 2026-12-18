//! BT 引擎负责解析下载来源、控制原生会话，并将事件和文件进度转换为 Rust 数据。
use std::{
    ffi::{CString, c_char, c_void},
    fs,
    path::{Path, PathBuf},
    ptr::NonNull,
};

use crate::{
    error::{TaskResult, failed, input},
    logging::{io_error, task_tag},
    task::{Protocol, Task, TaskFile, TaskParams},
};

mod ffi;
use ffi::*;
pub(crate) use ffi::{Batch, BtEvent, EventKind};

/// 根据已校验区间更新文件进度，只返回需要持久化的文件编号。
fn apply_ranges(files: &mut [TaskFile], ranges: &[FileRange]) -> Vec<u32> {
    let mut changed = Vec::new();
    // 文件和区间按原始编号升序排列，共用一个迭代器即可顺序匹配。
    let mut ranges = ranges.iter().peekable();
    for file in files {
        let Some(size) = file.size else { continue };
        let mut downloaded = Vec::new();
        while let Some(range) = ranges.next_if(|r| r.index <= file.index) {
            if range.index == file.index {
                downloaded.push(range.start..range.end);
            }
        }
        // 原生层只返回已校验的区间，空隙由 cover 补成待下载区间。
        let segments = crate::task::cover(size, downloaded);
        if file.segments.as_ref() != Some(&segments) {
            file.segments = Some(segments);
            changed.push(file.index);
        }
    }
    changed
}

/// 将任务 ID 转为以空字符结尾的 C 字符串。
fn native_infohash(task: &Task) -> TaskResult<CString> {
    CString::new(task.task_id.as_str()).map_err(failed)
}

/// 校验最终保存目录，防止包装目录被替换为文件或符号链接。
fn directory(task: &Task) -> TaskResult<CString> {
    let root = &task.directory;
    if !root.is_absolute() {
        return Err(input("BT 下载目录无效"));
    }
    if task.wrapper_path.wrapped() && fs::symlink_metadata(root).is_ok_and(|m| !m.is_dir()) {
        tracing::warn!(operation = "check_bt_directory", task = %task_tag(&task.task_id), "包装目录已被替换，拒绝访问");
        return Err(failed("BT 包装目录已被替换"));
    }
    CString::new(root.to_str().ok_or_else(|| input("BT 目录不是 UTF-8"))?).map_err(failed)
}

/// FFI 返回负数表示失败，零表示继续等待，正数表示操作已完成。
fn checked(call: impl FnOnce(*mut c_char, usize) -> i32) -> TaskResult<bool> {
    let mut error = [0; 512];
    match call(error.as_mut_ptr(), error.len()) {
        n if n < 0 => Err(native_failure(&error)),
        n => Ok(n > 0),
    }
}

/// 把磁力元数据保存为种子文件，供下次加载任务时复用。
fn archive_metadata(metadata: &LibTorrentTask, archive: &std::path::Path) -> TaskResult<()> {
    let bytes = metadata.torrent();
    if bytes.is_empty() {
        return Err(failed("未取得可归档的磁力元数据"));
    }
    let directory = archive.parent().ok_or_else(|| failed("种子归档目录无效"))?;
    fs::create_dir_all(directory)
        .inspect_err(|e| io_error("create_seed_dir", e))
        .map_err(failed)?;
    persist_seed(directory, archive, bytes)
}

/// 导入种子和磁力解析共用同一套写入步骤。临时文件与归档在同一目录，
/// 写完并同步成功后才替换旧种子，避免中途断电留下半份文件。
pub(crate) fn persist_seed(directory: &Path, archive: &Path, bytes: &[u8]) -> TaskResult<()> {
    let mut temporary = tempfile::NamedTempFile::new_in(directory)
        .inspect_err(|e| io_error("create_seed", e))
        .map_err(failed)?;
    std::io::Write::write_all(&mut temporary, bytes)
        .inspect_err(|e| io_error("write_seed", e))
        .map_err(failed)?;
    temporary
        .as_file()
        .sync_all()
        .inspect_err(|e| io_error("sync_seed", e))
        .map_err(failed)?;
    temporary
        .persist(archive)
        .inspect_err(|e| io_error("persist_seed", &e.error))
        .map_err(failed)?;
    Ok(())
}

/// 把原生错误缓冲区转换为任务错误。
fn native_failure(error: &[c_char]) -> crate::error::TaskError {
    failed(buffer_string(error))
}

/// 复制原生文件列表，默认全选，保留种子中的原始编号。
fn read_files(metadata: &LibTorrentTask) -> Vec<TaskFile> {
    metadata
        .files()
        .iter()
        .map(|file| TaskFile {
            index: file.index,
            relative_path: PathBuf::from(file.path()),
            size: Some(file.size),
            selected: true,
            segments: None,
        })
        .collect()
}

/// 只持有原生引擎，所有任务句柄和切换目录的异步结果归 C++ 管理。
#[derive(Default)]
pub(crate) struct TorrentEngine {
    /// 首次调度前为 None，引擎销毁时释放会话。
    engine: Option<NonNull<c_void>>,
}

// SAFETY: 会话不绑定创建线程，Manager 独占并串行访问，移动所有权不会并发使用指针。
unsafe impl Send for TorrentEngine {}

impl Drop for TorrentEngine {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.take() {
            // SAFETY: take 移出唯一会话指针，之后不能再次关闭。
            unsafe { lib_bt_close(engine.as_ptr()) };
        }
    }
}

impl TorrentEngine {
    /// 首次调度才初始化原生引擎。新建任务本轮只获取元数据，不放行正文。
    pub(crate) fn load(&mut self, task: &Task, config: &crate::config::Config) -> TaskResult<bool> {
        if self.engine.is_none() {
            let mut error = [0; 512];
            // libtorrent 构造时就会启动网络线程，必须在首次连接前装好代理。
            self.engine = Some(with_config(config, |settings| {
                // SAFETY: 配置和错误缓冲区在调用期间有效，返回的会话交给 self 托管。
                let ptr = unsafe { lib_bt_open(settings, error.as_mut_ptr(), error.len()) };
                NonNull::new(ptr).ok_or_else(|| {
                    tracing::error!(operation = "bt_open", "无法创建 libtorrent 会话");
                    native_failure(&error)
                })
            })?);
        }
        let infohash = native_infohash(task)?;
        let root = directory(task)?;
        // 优先加载归档种子，否则用磁力链接获取元数据。
        let seed = task.torrent_path.as_ref().and_then(|p| p.resolve(config));
        let magnet = seed.is_none();
        let source = seed
            .as_deref()
            .and_then(std::path::Path::to_str)
            .or(task.magnet_url.as_deref())
            .ok_or_else(|| input("缺少 BT 下载来源"))?;
        let source = CString::new(source).map_err(failed)?;
        // 使用归档种子时，原磁力链接仍可提供 peer 地址。
        let hint = task
            .magnet_url
            .as_deref()
            .map(CString::new)
            .transpose()
            .map_err(failed)?;
        // SAFETY: 会话已创建，所有 CString 在同步调用期间有效，原生端复制所需内容。
        checked(|err, len| unsafe {
            lib_bt_load(
                self.ptr(),
                infohash.as_ptr(),
                source.as_ptr(),
                magnet,
                hint.as_ref().map_or(std::ptr::null(), |url| url.as_ptr()),
                root.as_ptr(),
                err,
                len,
            )
        })
        .inspect_err(|_| tracing::error!(operation = "bt_load", task = %task_tag(&task.task_id), magnet, "加载 BT 下载来源失败"))
    }

    /// 取得已创建的会话指针，仅在 load 初始化后使用。
    fn ptr(&self) -> *mut c_void {
        self.engine.expect("已加载 BT 引擎").as_ptr()
    }

    /// 收到 Progress 且文件列表为空时，按 infohash 读取文件并按需归档种子。
    pub(crate) fn load_files(
        &self,
        task: &mut Task,
        config: &crate::config::Config,
    ) -> TaskResult<()> {
        use crate::task::TorrentLocation;
        let infohash = native_infohash(task)?;
        let mut error = [0; 512];
        // SAFETY: 会话与 infohash 在调用期间有效，返回的元数据由独立 owner 管理。
        let meta = unsafe {
            lib_task_file(
                self.ptr(),
                infohash.as_ptr(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if !meta.is_valid() {
            tracing::error!(operation = "bt_metadata", task = %task_tag(&task.task_id), "无法从 BT 会话取得文件列表");
            return Err(native_failure(&error));
        }
        if meta.files().is_empty() {
            return Err(failed("种子没有可下载文件"));
        }
        task.name = meta.name();
        task.files = read_files(&meta);
        task.total_size = Some(task.files.iter().filter_map(|f| f.size).sum());
        if task.torrent_path.is_some() {
            return Ok(());
        }
        let location = TorrentLocation::new(&task.task_id);
        let path = location
            .resolve(config)
            .ok_or_else(|| input("种子归档目录无效"))?;
        match archive_metadata(&meta, &path) {
            Ok(()) => task.torrent_path = Some(location),
            Err(_) => {
                tracing::warn!(operation = "bt_archive", task = %task_tag(&task.task_id), "磁力元数据归档失败，本次下载继续")
            }
        }
        Ok(())
    }

    /// 仅在最终路径已持久化后调用。路径切换尚未完成时返回 false。
    pub(crate) fn resume(&self, task: &Task) -> TaskResult<bool> {
        let infohash = native_infohash(task)?;
        let root = directory(task)?;
        let selected: Vec<_> = task
            .files
            .iter()
            .filter(|f| f.selected)
            .map(|f| f.index)
            .collect();
        // 包装路径为 None 表示尚未判重，空路径表示已确认无需包装。
        if selected.is_empty() || task.wrapper_path.pending() {
            return Err(input("BT 文件或路径未确认"));
        }
        // SAFETY: selected 中的原始文件编号连续存放，传递实际元素数，调用期间不修改。
        checked(|err, len| unsafe {
            lib_bt_resume(
                self.ptr(),
                infohash.as_ptr(),
                root.as_ptr(),
                selected.as_ptr(),
                selected.len(),
                err,
                len,
            )
        })
        .inspect_err(|_| tracing::error!(operation = "bt_resume", task = %task_tag(&task.task_id), selected_files = selected.len(), "切换下载目录或恢复 BT 传输失败"))
    }

    /// None 表示暂时取不到位图，Some 中的列表为空表示文件进度没有变化。
    pub(crate) fn update_segments(&self, task: &mut Task) -> TaskResult<Option<Vec<u32>>> {
        let hash = native_infohash(task)?;
        let mut ranges = Batch::empty();
        // SAFETY: ranges 独占输出批次，原生端按 FileRange 布局填充并移交所有权。
        if !checked(|err, len| unsafe {
            lib_bt_file_segments(self.ptr(), hash.as_ptr(), &mut ranges, err, len)
        })? {
            return Ok(None);
        }
        Ok(Some(apply_ranges(&mut task.files, ranges.items())))
    }

    /// 暂停并移除句柄，保留正文与分片。下次调度重新加载并校验已有数据。
    pub(crate) fn pause(&self, task: &Task) -> TaskResult<()> {
        self.stop(task, StopMode::Pause, None).map(|_| ())
    }

    /// 禁止移动网络时也要移除正在做种的已完成任务。
    pub(crate) fn pause_all(&self) -> TaskResult<()> {
        if let Some(engine) = self.engine {
            // SAFETY: 会话在调用期间存活，checked 提供有效的错误缓冲区。
            checked(|err, len| unsafe { lib_bt_pause_all(engine.as_ptr(), err, len) })?;
        }
        Ok(())
    }

    /// 先等待原生句柄停止和分片清理，再按用户选择删除正文，避免误删未选文件。
    pub(crate) fn delete(&self, task: &Task, config: &crate::config::Config) -> TaskResult<()> {
        // 未判重的磁力任务没有自己的保存路径，不能把初始目录交给原生层删除。
        let root = (!task.wrapper_path.pending())
            .then(|| directory(task))
            .transpose()?;
        if root.is_some()
            && fs::symlink_metadata(task.directory.join(".bt")).is_ok_and(|meta| !meta.is_dir())
        {
            return Err(failed("BT 分片目录已被替换"));
        }

        // 暂停、重启或做种结束后没有句柄，无需为清理文件而重建任务。
        if !self.stop(task, StopMode::DeletePartfile, root.as_ref())?
            && let Some(directory) = root
        {
            let archive = task
                .torrent_path
                .as_ref()
                .and_then(|p| p.resolve(config))
                .and_then(|p| CString::new(p.to_str()?).ok());
            let infohash = native_infohash(task)?;
            // SAFETY: 目录、归档和 infohash 都由本作用域持有，原生端不会保留指针。
            checked(|err, len| unsafe {
                lib_bt_remove_partfile(
                    directory.as_ptr(),
                    infohash.as_ptr(),
                    archive
                        .as_ref()
                        .map_or(std::ptr::null(), |path| path.as_ptr()),
                    err,
                    len,
                )
            })?;
        }
        if task.delete_files {
            Self::delete_files(task)?;
        }
        Ok(())
    }

    fn stop(&self, task: &Task, mode: StopMode, root: Option<&CString>) -> TaskResult<bool> {
        let Some(engine) = self.engine else {
            return Ok(false);
        };
        let infohash = native_infohash(task)?;
        // SAFETY: 会话在调用期间存活，停止模式与 C++ 的枚举值一致。
        checked(|err, len| unsafe {
            lib_bt_stop(
                engine.as_ptr(),
                infohash.as_ptr(),
                mode,
                root.map_or(std::ptr::null(), |path| path.as_ptr()),
                err,
                len,
            )
        })
    }

    /// 每轮从 session 取一次事件，所有记录共用同一批次。
    pub(crate) fn poll(&self) -> TaskResult<Batch<BtEvent>> {
        let mut batch = Batch::empty();
        if let Some(engine) = self.engine {
            // SAFETY: batch 为独占的空输出参数，成功后由 Rust 持有原生事件批次。
            checked(|err, len| unsafe { lib_bt_poll(engine.as_ptr(), &mut batch, err, len) })?;
        }
        Ok(batch)
    }

    /// 会话尚未创建时，首次调度会直接读取最新配置。
    pub(crate) fn configure(&self, config: &crate::config::Config) -> TaskResult<()> {
        if let Some(engine) = self.engine {
            with_config(config, |settings| {
                // SAFETY: 会话和配置在调用期间有效，原生端不会保留 Rust 指针。
                checked(|err, len| unsafe { lib_bt_configure(engine.as_ptr(), settings, err, len) })
            })?;
        }
        Ok(())
    }

    /// 预览阶段读取种子或磁力链接，返回完整任务结构。
    pub fn parse_task(params: &TaskParams) -> TaskResult<Task> {
        Self::parse_source(params).map(|(task, _)| task)
    }

    /// 返回任务及解析过的种子原文，供添加时归档。磁力链接暂时没有种子原文。
    pub fn parse_source(params: &TaskParams) -> TaskResult<(Task, Option<Vec<u8>>)> {
        match (&params.torrent_path, &params.magnet_url) {
            (Some(path), None) if path.is_absolute() => {
                let bytes = fs::read(path)
                    .inspect_err(|e| io_error("read_seed", e))
                    .map_err(|error| failed(format!("读取种子文件失败：{error}")))?;
                Ok((Self::parse_bytes(params, &bytes, false)?, Some(bytes)))
            }
            (Some(_), None) => Err(input("种子源路径必须为绝对路径")),
            (None, Some(magnet)) => Ok((Self::parse_bytes(params, magnet.as_bytes(), true)?, None)),
            _ => Err(input("请提供磁力链接或种子文件")),
        }
    }

    /// 通过磁力的 infohash 查找归档，校验内容后复用元数据，保留原任务标识。
    pub(crate) fn restore_metadata(task: &mut Task, documents: &std::path::Path) {
        use crate::task::TorrentLocation;

        let primary = TorrentLocation::new(&task.task_id);
        let previous = task
            .torrent_path
            .take()
            .filter(|location| *location != primary);
        // 先尝试已记录的归档，再尝试按当前任务 ID 命名的归档。
        for location in previous.into_iter().chain(std::iter::once(primary)) {
            let Some(path) = location.resolve_in_documents(documents) else {
                continue;
            };
            if !path.is_file() {
                continue;
            }
            let params = TaskParams {
                app_id: task.client_id.clone(),
                task_id: Some(task.task_id.clone()),
                torrent_path: Some(path.clone()),
                ..Default::default()
            };
            match Self::parse_task(&params) {
                Ok(parsed) if !parsed.files.is_empty() => {
                    if task.files.is_empty() {
                        task.files = parsed.files;
                        task.name = parsed.name;
                        task.total_size = parsed.total_size;
                    }
                    task.torrent_path = Some(location);
                    tracing::info!(operation = "bt_restore", task = %task_tag(&task.task_id), "已复用归档种子");
                    return;
                }
                Ok(_) => {
                    tracing::warn!(operation = "bt_restore", task = %task_tag(&task.task_id), "归档种子不含可下载文件")
                }
                Err(_) => {
                    tracing::warn!(operation = "bt_restore", task = %task_tag(&task.task_id), "归档种子不可用，尝试其他来源");
                }
            }
            match remove_file_if_present(&path) {
                Ok(()) => {
                    tracing::info!(operation = "bt_remove_archive", task = %task_tag(&task.task_id), "已清理无效归档")
                }
                Err(_) => {
                    tracing::warn!(operation = "bt_remove_archive", task = %task_tag(&task.task_id), "清理无效归档失败")
                }
            }
        }
    }

    /// 解析种子字节或磁力链接，并核对预览阶段传入的任务 ID。
    pub(super) fn parse_bytes(params: &TaskParams, bytes: &[u8], magnet: bool) -> TaskResult<Task> {
        // 首次解析优先 v1。App 从 v2 磁力预览切换到归档文件时，仍需校验原 v2 ID。
        let restore_v2 = !magnet && params.task_id.as_ref().is_some_and(|id| id.len() == 64);
        let mut error = [0; 512];
        // SAFETY: 输入字节在解析期间有效，传入真实长度，结果不借用输入。
        let metadata = unsafe {
            lib_torrent_parse(
                bytes.as_ptr(),
                bytes.len(),
                magnet,
                restore_v2,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if !metadata.is_valid() {
            tracing::warn!(
                operation = "bt_parse",
                magnet,
                "libtorrent 无法解析下载来源"
            );
            return Err(input(format!(
                "libtorrent 解析失败：{}",
                buffer_string(&error)
            )));
        }
        let id = metadata.id();
        if let Some(expected) = &params.task_id
            && !id.eq_ignore_ascii_case(expected)
        {
            tracing::warn!(operation = "bt_verify", task = %task_tag(expected), magnet, "来源与预览时的 infohash 不一致");
            return Err(input("种子或磁力链接与预览时的 infohash 不一致"));
        }
        let name = metadata.name();
        let name = if name.is_empty() { id.clone() } else { name };
        let mut task = Task::draft(params, Protocol::Torrent, id, name);
        task.files = read_files(&metadata);
        task.total_size =
            (!task.files.is_empty()).then(|| task.files.iter().filter_map(|file| file.size).sum());
        tracing::info!(operation = "bt_parse", task = %task_tag(&task.task_id), magnet, files = task.files.len(), size = task.total_size, "BT 来源解析完成");
        Ok(task)
    }

    /// 停止正文作业后，只清理任务的文件及空目录。
    fn delete_files(task: &Task) -> TaskResult<()> {
        // 未确认保存路径时，目录下的同名文件可能属于其他任务。
        if task.wrapper_path.pending() {
            return Ok(());
        }
        if task.directory.as_os_str().is_empty() {
            return Err(input("BT 下载目录未解析"));
        }
        if task.wrapper_path.wrapped()
            && fs::symlink_metadata(&task.directory).is_ok_and(|metadata| !metadata.is_dir())
        {
            return Err(failed("BT 包装目录已被替换"));
        }
        for file in task.files.iter().filter(|file| file.selected) {
            let path = task
                .file_path(file)
                .ok_or_else(|| failed("BT 文件路径无效"))?;
            // 不沿种子路径中的符号链接删除文件。
            if path
                .ancestors()
                .skip(1)
                .take_while(|parent| *parent != task.directory)
                .any(|parent| fs::symlink_metadata(parent).is_ok_and(|meta| !meta.is_dir()))
            {
                return Err(failed("BT 文件目录已被替换"));
            }
            if fs::symlink_metadata(&path).is_ok_and(|meta| !meta.is_file()) {
                return Err(failed("BT 文件已被替换"));
            }
            remove_file_if_present(&path)?;
            // 从内向外尝试删除空目录，保留下载根目录和非空目录。
            for parent in path
                .ancestors()
                .skip(1)
                .take_while(|parent| *parent != task.directory)
            {
                remove_empty_dir(parent)?;
            }
        }
        if task.wrapper_path.wrapped() {
            remove_empty_dir(&task.directory)?;
        }
        Ok(())
    }
}

/// 共享目录或已移除的目录不需清理，其他 I/O 错误由调用方处理。
fn remove_empty_dir(path: &std::path::Path) -> TaskResult<()> {
    use std::io::ErrorKind;
    match fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::DirectoryNotEmpty
            ) =>
        {
            Ok(())
        }
        Err(error) => {
            io_error("remove_bt_directory", &error);
            Err(failed(error))
        }
    }
}

/// 文件已经不存在时也视为清理成功。
fn remove_file_if_present(path: &std::path::Path) -> TaskResult<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => {
            io_error("remove_bt_file", &error);
            Err(failed(error))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_partfile_cleanup_preserves_payload_and_can_be_retried() {
        use crate::task::{TorrentLocation, WrapperPath};

        let seed = b"d4:infod6:lengthi5e4:name8:test.bin12:piece lengthi16384e6:pieces20:12345678901234567890ee";
        for active in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let config = crate::config::Config {
                client_id: "test".into(),
                document_path: tmp.path().into(),
                max_concurrent_downloads: 1,
                dl_rate_limit: 0,
                ul_rate_limit: 0,
                proxy: None,
                trackers: vec![],
                seed_ratio_limit: 0,
                max_retries: 0,
                network_type: 1,
                allow_mobile_data: false,
            };
            let mut engine = TorrentEngine::default();
            let mut task = TorrentEngine::parse_bytes(&TaskParams::default(), seed, false).unwrap();
            task.wrapper_path = WrapperPath::Original;
            task.directory = tmp.path().join("download");
            task.delete_files = true;
            let location = TorrentLocation::new(&task.task_id);
            fs::create_dir_all(tmp.path().join("torrent")).unwrap();
            fs::write(location.resolve(&config).unwrap(), seed).unwrap();
            task.torrent_path = Some(location);
            fs::create_dir_all(task.directory.join(".bt")).unwrap();
            let payload = task.directory.join("test.bin");
            fs::write(&payload, b"hello").unwrap();
            if active {
                engine.load(&task, &config).unwrap();
            }
            // 用非空目录稳定触发删除失败，不能误删其中的文件或报告成功。
            let part = task.directory.join(format!(".bt/.{}.parts", task.task_id));
            fs::create_dir(&part).unwrap();
            let unrelated = part.join("other");
            fs::write(&unrelated, b"keep").unwrap();
            let error = engine.delete(&task, &config).unwrap_err().to_string();
            if active {
                assert!(error.contains("BT 删除失败"), "{error}");
            } else {
                assert!(error.contains("BT 分片文件已被替换"), "{error}");
            }
            assert_eq!(fs::read(&unrelated).unwrap(), b"keep");
            assert_eq!(fs::read(&payload).unwrap(), b"hello");
            fs::remove_file(unrelated).unwrap();
            fs::remove_dir(&part).unwrap();
            engine.delete(&task, &config).unwrap();
            assert!(!payload.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn deleting_selected_files_rejects_replaced_parents_and_keeps_unselected_files() {
        let tmp = tempfile::tempdir().unwrap();
        let mut task = Task::draft(
            &TaskParams::default(),
            Protocol::Torrent,
            "a".repeat(40),
            "pair".into(),
        );
        task.wrapper_path = crate::task::WrapperPath::Original;
        task.directory = tmp.path().join("download");
        fs::create_dir_all(&task.directory).unwrap();
        for (index, name) in ["pair/selected", "pair/other"].iter().enumerate() {
            task.files.push(TaskFile {
                index: index as u32,
                relative_path: name.into(),
                selected: index == 0,
                size: None,
                segments: None,
            });
        }
        let directory = task.directory.join("pair");
        let outside = tmp.path().join("selected");
        fs::write(&outside, b"unrelated").unwrap();
        std::os::unix::fs::symlink(tmp.path(), &directory).unwrap();
        assert!(TorrentEngine::delete_files(&task).is_err());
        assert_eq!(fs::read(outside).unwrap(), b"unrelated");
        fs::remove_file(&directory).unwrap();
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("selected"), b"selected").unwrap();
        fs::write(directory.join("other"), b"other").unwrap();
        TorrentEngine::delete_files(&task).unwrap();
        assert!(!directory.join("selected").exists());
        assert_eq!(fs::read(directory.join("other")).unwrap(), b"other");
    }

    #[test]
    fn file_array_preserves_indices_across_padding() {
        // 中间的填充文件占用编号 1，Rust 只应拿到两个真实文件。
        let seed = concat!(
            "d4:infod5:filesl",
            "d6:lengthi4096e4:pathl1:aee",
            "d4:attr1:p6:lengthi12288e4:pathl4:.pad5:12288ee",
            "d6:lengthi1e4:pathl1:bee",
            "e4:name4:pair12:piece lengthi16384e6:pieces40:",
            "1234567890123456789012345678901234567890ee"
        );
        let task =
            TorrentEngine::parse_bytes(&TaskParams::default(), seed.as_bytes(), false).unwrap();
        // 此时原生结果已释放，路径和名称仍可由 Rust 独立读取。
        assert_eq!(task.name, "pair");
        assert_eq!(task.total_size, Some(4097));
        assert_eq!(task.files.len(), 2);
        assert_eq!(task.files[0].index, 0);
        assert_eq!(task.files[1].index, 2);
        assert!(task.files[0].relative_path.ends_with("a"));
        assert!(task.files[1].relative_path.ends_with("b"));
    }

    #[test]
    fn magnet_without_files_is_distinct_from_parse_failure() {
        let params = TaskParams::default();
        let magnet = b"magnet:?xt=urn:btih:2091747a16babfbfd87a6e557d96f3004767cf6b";
        let task = TorrentEngine::parse_bytes(&params, magnet, true).unwrap();
        assert!(task.files.is_empty());
        assert_eq!(task.total_size, None);
        assert!(TorrentEngine::parse_bytes(&params, b"invalid", false).is_err());
    }
}
