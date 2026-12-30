//! 任务身份、用户意图和只读状态。数据结构同时用于内存与持久化引擎。
use std::num::NonZeroU64;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Protocol {
    Http,
    Bt,
    Ed2k,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Direction {
    Download,
    Upload,
}

/// 持久化实例由库标识和添加命令序号组成。内存引擎使用独立的进程序号。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TaskId(pub(crate) i64, pub(crate) i64);

impl TaskId {
    /// 仅用于当前库内的缺省展示名。控制任务仍必须携带完整实例号。
    pub fn sequence(self) -> i64 {
        self.1
    }
}

/// 指纹由协议生成，目标由调用方规范化并包含用户作用域。不得传入凭据原文。
#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TaskKey {
    pub protocol: Protocol,
    pub fingerprint: String,
    pub destination: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SharePolicy {
    #[default]
    Unlimited,
    Ratio(NonZeroU64),
    /// 下载完成后的累计可服务秒数。暂停、离线、撤权和重启间隔不计入。
    Seconds(NonZeroU64),
    StopOnCompletion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum Download {
    Queued,
    Active,
    Stopping,
    Paused,
    Completed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum Share {
    Unsupported,
    Waiting,
    Available,
    Serving,
    Stopping,
    Paused,
    Stopped,
    TargetReached,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct Snapshot {
    pub protocol: Protocol,
    pub download: Download,
    pub completed_at_ms: Option<u64>,
    pub share: Share,
    pub policy: SharePolicy,
    /// 独立于暂停、收尾和策略达标。只有显式恢复分享才会清除。
    pub manual_stop: bool,
    pub paused: bool,
    pub deleting: bool,
    pub size: u64,
    /// 用户选择的完整内容长度。未知长度流在明确结束前为 None，空文件为 Some(0)。
    pub selected_size: Option<u64>,
    /// 用户选中并已写入的去重字节。未经持久化校验的字节在重启后不计入。
    pub written: u64,
    pub verified: u64,
    /// 已完成文件同步和断点事务的字节数。内存引擎恒为零。
    pub recoverable: u64,
    pub uploaded: u128,
    pub served: std::time::Duration, // 完成后实际可提供分享的时长
    pub shareable: u64,              // 已校验且有分享授权的内容字节
}

impl Snapshot {
    /// 完成且不再提供分享。下载中一时还没有可分享分片，仍需保留来源。
    pub(crate) fn sharing_finished(&self) -> bool {
        self.download == Download::Completed
            && (self.shareable == 0 || matches!(self.share, Share::Stopped | Share::TargetReached))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Error {
    /// 控制器已停止，或者尚未完成的回执已失去执行者。
    Closed,
    /// 当前没有可供启动控制器的异步运行时。
    NoRuntime,
    Storage,      // 数据库或文件操作失败
    InvalidStore, // 非本内核的数据库、格式损坏或版本不匹配
    FileChanged,  // 登记路径不可用或文件不符合访问条件
    /// 待处理工作已达上限，本次请求尚未受理。
    Busy,
    /// 本次正文的适用范围内存在显式禁用。
    Blocked,
    /// 本次申请已经到达截止时间。
    TimedOut,
    /// 操作编号不在本次会话的可查询范围内，禁止自动重新执行。
    UnknownOperation,
    /// 当前进程的唯一编号已耗尽。
    IdExhausted,
    Missing,
    Conflict,
    InvalidInput,
    Paused,
    Draining,
    Deleting,
    Stale,
    Unsupported,
    NotVerified,
    HashConflict, // 同一份数据只满足混合种子中的一种协议摘要
    SharingStopped,
    Completed,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed => "下载控制器已关闭",
            Self::Storage => "持久化操作失败",
            Self::InvalidStore => "任务库格式或版本不匹配",
            Self::FileChanged => "无法按登记路径访问文件",
            Self::NoRuntime => "缺少异步运行时",
            Self::Busy => "资源暂不可用或等待队列已满",
            Self::Blocked => "正文传输已禁用",
            Self::TimedOut => "请求已超时",
            Self::UnknownOperation => "操作不存在或回执已过期",
            Self::IdExhausted => "编号已耗尽",
            Self::Missing => "任务不存在",
            Self::Conflict => "请求与已有记录冲突",
            Self::InvalidInput => "参数不合法",
            Self::Paused => "任务已暂停",
            Self::Draining => "正在等待旧作业退出",
            Self::Deleting => "任务正在删除",
            Self::Stale => "运行回执已失效",
            Self::Unsupported => "协议不支持该操作",
            Self::NotVerified => "内容尚未校验通过",
            Self::HashConflict => "混合种子的两套校验结果不一致",
            Self::SharingStopped => "任务已停止分享",
            Self::Completed => "任务下载已完成",
        })
    }
}

impl std::error::Error for Error {}

/// 当前可分享的已验证内容范围。发布策略由具体协议决定。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Partial,  // 至少一片已落盘且获准分享
    Complete, // 完整文件已验证且分享策略允许
}
