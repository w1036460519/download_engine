//! HTTP 接口返回给 App 的只读快照。类型名沿用 Ffi，实际通过 JSON 传输。
use crate::{
    config::Config,
    http::parts::HttpPart,
    task::{Protocol, Segment, SnapshotKind, Status, Task, TaskFile},
};
use serde::Serialize;
use std::path::PathBuf;

/// 列表、增量和详情共享的任务数据，创建后不再借用管理器或数据库。
/// 大小和进度按字节计，速率按字节每秒计，时间为 Unix 毫秒。
#[derive(Clone, Serialize)]
pub(crate) struct TaskFfi {
    /// 与 protocol、task_id 共同组成客户端更新列表时使用的任务键。
    pub app_id: String,
    pub task_id: String,
    pub name: String,
    /// 任务实际保存目录，已包含为避让重名而创建的子目录。
    #[serde(serialize_with = "serialize_path")]
    pub save_path: PathBuf,
    pub magnet_url: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_path"
    )]
    pub torrent_path: Option<PathBuf>,
    pub protocol: Protocol,
    /// 对应 Status::code 的客户端编号。
    pub status: u8,
    /// 未知大小返回 null，BT 按已选文件合计。
    pub total_size: Option<u64>,
    pub downloaded: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    /// -1 表示无实时值，0 表示尚未测得下载流量。
    pub download_rate: f64,
    /// 仅 BT 下载期间可能有值，其他情况返回 null。
    pub upload_rate: Option<f64>,
    /// 仅详情返回的展示分片，续传依据是文件区间和资源校验信息。
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub http_parts: Vec<HttpPart>,
    pub max_download_rate: f64,
    pub max_upload_rate: Option<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub download_rate_history: Vec<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub upload_rate_history: Vec<f64>,
    pub created_at: u64,
    pub modified_at: u64,
    /// 未完成时为 0。
    pub completed_at: u64,
    /// 多文件 BT 任务按目录展示，即使只选择其中一个文件。
    pub is_directory: bool,
    /// 存在的任务固定为 false。已删除任务单独返回任务键和 deleted=true。
    pub deleted: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<TaskFileFfi>,
}

/// 目录浏览、任务详情和种子预解析共用的文件数据。
/// 未关联任务的目录项没有任务索引、选择状态或任务进度。
#[derive(Clone, Serialize)]
pub(crate) struct TaskFileFfi {
    pub index: Option<u32>,
    pub name: String,
    /// 任务文件相对实际保存目录的路径，未关联任务时仅包含目录项名称。
    #[serde(serialize_with = "serialize_path")]
    pub path: PathBuf,
    /// 物理路径。种子预解析阶段尚未分配目标位置，此时为 null。
    #[serde(serialize_with = "serialize_optional_path")]
    pub full_path: Option<PathBuf>,
    pub size: Option<u64>,
    pub downloaded: Option<u64>,
    /// 仅在目录浏览时查询。文件系统不支持创建时间时省略，不用修改时间代替。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<u64>,
    pub selected: Option<bool>,
    pub is_directory: bool,
    pub task_id: Option<String>,
    /// 文件内的字节区间，末尾偏移不计入。目录列表和没有区间信息的文件省略此字段。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments: Option<Vec<Segment>>,
}

fn serialize_path<S: serde::Serializer>(
    path: &std::path::Path,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&path.to_string_lossy())
}

fn serialize_optional_path<S: serde::Serializer>(
    path: &Option<PathBuf>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    path.as_deref()
        .map(std::path::Path::to_string_lossy)
        .serialize(serializer)
}

impl TaskFile {
    /// 文件浏览只需索引、选择状态和已下载字节数来判断能否打开，无需复制所有区间。
    fn summary(&self, task_id: &str) -> TaskFileFfi {
        TaskFileFfi {
            index: Some(self.index),
            name: self
                .relative_path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            path: self.relative_path.clone(),
            full_path: None,
            size: self.size,
            downloaded: self.downloaded_bytes(),
            selected: Some(self.selected),
            created_at: None,
            is_directory: false,
            task_id: Some(task_id.to_owned()),
            segments: None,
        }
    }

    pub fn snapshot(&self, task_id: &str) -> TaskFileFfi {
        TaskFileFfi {
            segments: self.segments.clone(),
            ..self.summary(task_id)
        }
    }
}

impl Task {
    pub(crate) fn file_snapshot(&self, file: &TaskFile, kind: SnapshotKind) -> TaskFileFfi {
        let mut result = match kind {
            SnapshotKind::List => file.summary(&self.task_id),
            SnapshotKind::Detail => TaskFileFfi {
                full_path: self.file_path(file),
                ..file.snapshot(&self.task_id)
            },
        };
        // HTTP 每个任务只有一个文件。运行中的任务进度比上次持久化的区间更及时。
        if self.protocol == Protocol::Http
            && (self.status == Status::Downloading || result.downloaded.is_none())
        {
            result.downloaded = Some(self.total_done);
        }
        result
    }

    /// 列表和增量只构造摘要，避免每次轮询都复制文件、分片和历史曲线。
    pub(crate) fn snapshot(&self, kind: SnapshotKind, config: &Config) -> TaskFfi {
        let detail = kind == SnapshotKind::Detail;
        let files = if detail {
            self.files
                .iter()
                .map(|file| self.file_snapshot(file, kind))
                .collect()
        } else {
            Vec::new()
        };
        TaskFfi {
            app_id: self.client_id.clone(),
            task_id: self.task_id.clone(),
            name: self.name.clone(),
            save_path: self.directory.clone(),
            magnet_url: self.magnet_url.clone(),
            torrent_path: if detail {
                self.torrent_path
                    .as_ref()
                    .and_then(|path| path.resolve(config))
            } else {
                None
            },
            protocol: self.protocol,
            status: self.status.code(),
            total_size: self.total_size,
            downloaded: self.total_done,
            last_error: self.message.clone(),
            failure_kind: self.failure_kind.clone(),
            http_status: self.http_status,
            download_rate: self.rate,
            upload_rate: if self.status == Status::Downloading {
                self.upload_rate
            } else {
                None
            },
            http_parts: if detail {
                self.http_parts.snapshot()
            } else {
                Vec::new()
            },
            max_download_rate: self.max_rate,
            max_upload_rate: self.max_upload_rate,
            download_rate_history: if detail {
                self.download_rate_history.clone()
            } else {
                Vec::new()
            },
            upload_rate_history: if detail {
                self.upload_rate_history.clone()
            } else {
                Vec::new()
            },
            created_at: self.created_at,
            modified_at: self.modified_at,
            completed_at: self.completed_at,
            is_directory: self.protocol == Protocol::Torrent && self.files.len() > 1,
            deleted: false,
            files,
        }
    }
}
