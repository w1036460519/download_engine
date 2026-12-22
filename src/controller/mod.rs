//! 单写者控制器。控制消息带背压，执行者只在真正能够传输时申请名额。
mod disk;
mod handle;
pub use handle::EngineHandle;
mod catalog;
pub use catalog::BtOutputs;
mod diagnostics;
mod lookup;
mod management;
pub use diagnostics::{LimitView, SavedLimit, SessionView, TrafficView};
mod operation;
pub use disk::UploadBuffer;
pub use management::Management;
use management::Query;
mod scheduler;
mod worker;

use crate::network::{ChannelLease, Network, NetworkError, Source, SourceSpec};
use crate::storage::{Checkpoint, Synced};
pub use operation::{OperationId, Phase, Receipt};
pub use scheduler::Lease;
pub(crate) use scheduler::Probe;

use crate::transfer::{DiskId, DiskUsage, WindowConfig, WindowUsage};
use crate::{Bandwidth, Error, Protocol, SharePolicy, Snapshot, TaskId, TaskKey};
use scheduler::{Release, Request};
use std::{num::NonZeroUsize, ops::Range, sync::Arc};
use tokio::sync::oneshot;

/// 同时执行的工作上限。零表示暂停新准入，调低上限不会强行中止现有作业。
#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Slots {
    pub downloads: usize, // 有实际正文工作的任务数
    pub uploads: usize,   // 正在服务的上传请求数
}

/// 由运行时提供资源边界，不依赖进程内的全局默认值。
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub slots: Slots,
    pub windows: WindowConfig,
    pub queue_capacity: NonZeroUsize, // 消息、只读查询、等待命令和就绪请求分别受此上限约束
    pub completed_history: NonZeroUsize, // 可按编号重查的已完成命令数
}

/// 用户意图的作用域。恢复时只解除同一个作用域的暂停。
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Target {
    All,
    Protocol(Protocol),
    Task(TaskId),
}

impl Target {
    pub(crate) fn matches(self, task: TaskId, protocol: Protocol) -> bool {
        match self {
            Self::All => true,
            Self::Protocol(p) => p == protocol,
            Self::Task(id) => id == task,
        }
    }
}

/// 由持久化 Manager 提供，随第一次建档提交。运行时不解析、不记录来源参数。
/// data 最大 4 MiB，可包含签名链接，不应放入调试输出、事件或公开任务列表。
pub struct TaskInput {
    pub data: Vec<u8>,
    pub policy: Option<SharePolicy>,
}

/// 所有变更命令按目标串行。命令内使用永不复用的任务实例号。
#[derive(Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Command {
    /// 先登记磁力来源和目标作用域，不创建文件。重复添加保留已解析状态及暂停意图。
    PrepareMagnet {
        key: TaskKey,
        paused: bool,
    },
    /// 将校验完整的种子及已授权文件原地绑定到磁力任务。拒绝修改已有绑定。
    BindMagnet {
        task: TaskId,                   // 必须仍是原来的实例
        key: TaskKey,                   // 原始磁力来源指纹与目标作用域
        fingerprint: String,            // 经校验的完整种子指纹
        layout: crate::storage::Layout, // 调用方已授权的文件映射
    },
    /// 在持久化模式创建显式文件清单。所有真实路径由调用方提供，禁止覆盖已有文件。
    AddLayout {
        key: TaskKey,
        layout: crate::storage::Layout,
        paused: bool,
    },
    Add {
        key: TaskKey,
        size: u64,
        paused: bool,
    },
    /// 按原始非填充文件顺序改选。None 跳过，已选文件保持原路径。
    SelectBt {
        task: TaskId,
        /// 用户提交改选时携带所见版本，控制器内部显式调用允许不提供。
        expected: Option<OperationId>,
        outputs: Vec<Option<std::path::PathBuf>>,
    },
    Pause(Target),
    Resume(Target),
    Remove(TaskId), // 移除任务及断点，保留用户文件
    /// 移除任务并尽力清理登记的普通文件。文件删除失败只写日志，不阻止移除任务。
    Purge(TaskId),
    /// 等待所有读写退出，将已同步完整的单文件发布到未占用的绝对路径。
    Finalize(TaskId, std::path::PathBuf),
    /// 全局分享许可，关闭时撤销所有上传，不改变单任务手动停止和分享策略。
    GlobalSharing(bool),
    Sharing(TaskId, bool),
    Policy(TaskId, SharePolicy),
    Priority(TaskId, u8), // 数值越大，竞争时优先级越高
    SetSlots(Slots),
    /// 只改一个正文上限。expected 为读到的设置版本，首次设置传 None。
    /// 不保存运行期 Peer 编号。Unlimited 撤销上限，但保留版本，防止旧表单覆盖。
    SetLimit {
        scope: crate::Scope,
        expected: Option<OperationId>,
        limit: crate::Limit,
    },
}

/// 添加返回新建或已存在的任务实例，其他操作返回 Applied。
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Outcome {
    Added(TaskId),
    Applied,
}

/// 用户手动暂停和两个上层开关分别记录，便于解释阻塞原因。
#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize)]
pub struct TaskView {
    /// 仅供本机调度判定。普通查询不会触发文件访问。
    #[serde(skip)]
    pub(crate) needs_prepare: bool,
    pub task: Snapshot,
    /// 恢复时无法安全访问输出。父目录暂时不可达时可显式继续该任务，其它异常须排查后重开任务库。
    pub recovery_blocked: bool,
    /// 已绑定 BT 文件映射的版本。未绑定和其他协议无此字段值。
    pub layout_revision: Option<OperationId>,
    pub global_paused: bool,
    pub protocol_paused: bool,
    pub priority: u8,
}

impl TaskView {
    pub(crate) fn paused_or_deleting(&self) -> bool {
        self.task.deleting
            || self.task.paused
            || self.protocol_paused
            || self.global_paused
            || self.recovery_blocked
    }
}

type Reply<T> = oneshot::Sender<Result<T, Error>>;

/// 来源只能在所属任务阶段登记。控制器原子检查阶段，避免异步拨号跨过文件绑定。
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourcePhase {
    Magnet,         // 完整身份确认前的元数据请求
    Transfer,       // 常规正文会话
    PrivateTracker, // 由当前私有 Tracker 授权的正文会话
}

// 控制器只提供指定任务的查源和发布许可。索引的去重、会话和报文仍由协议维护。
pub(crate) trait PublicationIndex: Send + Sync {
    fn reconcile(
        &self,
        task: Option<TaskId>,
        access: &dyn Fn(TaskId, u64) -> (bool, Option<crate::model::Coverage>),
    );
}

enum Message {
    PrepareTask(TaskId, Reply<()>),
    TrackerResume(TaskId, Option<Vec<u8>>, Reply<Option<Vec<u8>>>),
    ServerLease(
        std::sync::Weak<dyn PublicationIndex>,
        Reply<Result<crate::network::ServerLease, NetworkError>>,
    ),
    Ed2kTask(TaskId, Reply<()>),
    KadLease(Reply<Result<crate::network::KadLease, NetworkError>>),
    DhtLease(Reply<Result<crate::network::DhtLease, NetworkError>>),
    Discover(
        TaskId,
        crate::network::DiscoveryKind,
        SourcePhase,
        Reply<Result<crate::network::Discovery, NetworkError>>,
    ),
    FindAdded(
        TaskKey,
        Option<crate::storage::Layout>,
        Reply<Option<TaskId>>,
    ),
    OwnedPaths(Vec<std::path::PathBuf>, Reply<Vec<bool>>),
    SingleOutput(TaskId, Protocol, Reply<std::path::PathBuf>),
    CheckHttp(TaskId, String, Reply<()>),
    CheckP2pSource(
        TaskId,
        TaskKey,
        Option<crate::storage::Layout>,
        Reply<Option<Arc<crate::storage::Managed>>>,
    ),
    Ed2kHashes(TaskId, Option<Vec<u8>>, Reply<Option<Vec<u8>>>),
    HttpProbe(TaskId, String, Reply<Probe>),
    HttpBody(Lease, u64, Option<u64>, Reply<()>),
    Register(
        TaskId,
        SourcePhase,
        Box<SourceSpec>,
        crate::network::Registration,
        Reply<Result<Source, NetworkError>>,
    ),
    Channel(
        Source,
        crate::Direction,
        Option<ChannelLease>,
        Reply<Result<ChannelLease, NetworkError>>,
    ),
    Unit(Lease, Box<crate::storage::Unit>, Reply<()>),
    Units(TaskId, Reply<Vec<crate::storage::Unit>>),
    Changed(Lease, Reply<()>),
    End(Lease, Option<crate::storage::StreamEnd>, Reply<()>),
    Online(bool, Reply<()>),
    TaskInputs(Option<TaskId>, Reply<Vec<(TaskId, Vec<u8>)>>),
    ResumePending(Reply<Vec<Receipt>>),
    Submit(
        Command,
        Option<Box<crate::bt::catalog::Import>>,
        Option<TaskInput>,
        Reply<Receipt>,
    ),
    CachedMetadata(crate::bt::catalog::Hashes, Reply<Option<Arc<[u8]>>>),
    RememberMetadata(TaskId, Arc<[u8]>, Reply<()>),
    RegisterDirectories(TaskId, Vec<std::path::PathBuf>, Reply<()>),
    FindImport(String, Reply<Option<TaskId>>),
    BtOutputs(TaskId, Reply<BtOutputs>),
    RestoreImport(
        TaskId,
        String,
        Reply<(crate::bt::catalog::Exchange, Vec<u8>)>,
    ),
    Checkpoint(Lease, Box<Synced>, Reply<()>),
    Checkpoints(TaskId, Reply<Vec<Checkpoint>>),
    Shutdown(Reply<()>),
    Ready(Request),
    Verified(Lease, Range<u64>, Reply<()>),
    Prepare(Lease, Reply<crate::storage::Verification>),
    Complete(
        Lease,
        Option<Result<crate::storage::CheckedFile, Error>>,
        Reply<()>,
    ),
    Close,
}

impl EngineHandle {
    // 在同一次控制器查询中核对来源和实例，返回该时刻的不可变布局。未绑定的磁链没有磁盘清单。
    pub(crate) async fn check_p2p_source(
        &self,
        id: TaskId,
        key: TaskKey,
        layout: Option<crate::storage::Layout>,
    ) -> Result<Option<Arc<crate::storage::Managed>>, Error> {
        self.call(|tx| Message::CheckP2pSource(id, key, layout, tx))
            .await
    }

    pub(crate) async fn ed2k_hashes(
        &self,
        id: TaskId,
        hashes: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.call(|tx| Message::Ed2kHashes(id, hashes, tx)).await
    }

    pub(crate) async fn check_http(&self, id: TaskId, fingerprint: String) -> Result<(), Error> {
        self.call(|tx| Message::CheckHttp(id, fingerprint, tx))
            .await
    }

    pub(crate) async fn http_probe(&self, id: TaskId, fingerprint: String) -> Result<Probe, Error> {
        self.call(|tx| Message::HttpProbe(id, fingerprint, tx))
            .await
    }
    /// 返回共享的网络管理器。首次登记来源前须通过 configure 明确资源边界。
    pub fn network(&self) -> Network {
        self.network.clone()
    }

    /// 为指定实例登记驱动已验证的来源。拒绝协议不符、已删除或不符合策略的来源。
    pub async fn register_source(
        &self,
        task: TaskId,
        spec: SourceSpec,
    ) -> Result<Source, NetworkError> {
        self.register_at(
            task,
            SourcePhase::Transfer,
            spec,
            crate::network::Registration::Standard,
        )
        .await
    }

    pub(crate) async fn server_lease(
        &self,
        catalog: &Arc<impl PublicationIndex + 'static>,
    ) -> Result<crate::network::ServerLease, NetworkError> {
        let index = Arc::downgrade(catalog);
        self.call(|tx| Message::ServerLease(index, tx)).await?
    }
    pub(crate) async fn ed2k_task(&self, id: TaskId) -> Result<(), Error> {
        self.call(|tx| Message::Ed2kTask(id, tx)).await
    }
    pub(crate) async fn kad_lease(&self) -> Result<crate::network::KadLease, NetworkError> {
        self.call(Message::KadLease).await?
    }
    pub(crate) async fn dht_lease(&self) -> Result<crate::network::DhtLease, NetworkError> {
        self.call(Message::DhtLease).await?
    }
    pub(crate) async fn tracker_resume(
        &self,
        id: TaskId,
        data: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.call(|tx| Message::TrackerResume(id, data, tx)).await
    }

    pub(crate) async fn discover(
        &self,
        task: TaskId,
        phase: SourcePhase,
    ) -> Result<crate::network::Discovery, NetworkError> {
        self.discover_with(task, phase, crate::network::DiscoveryKind::Tracker)
            .await
    }
    pub(crate) async fn discover_with(
        &self,
        task: TaskId,
        phase: SourcePhase,
        kind: crate::network::DiscoveryKind,
    ) -> Result<crate::network::Discovery, NetworkError> {
        self.call(|tx| Message::Discover(task, kind, phase, tx))
            .await?
    }

    pub(crate) async fn register_at(
        &self,
        task: TaskId,
        phase: SourcePhase,
        spec: SourceSpec,
        kind: crate::network::Registration,
    ) -> Result<Source, NetworkError> {
        self.call(|tx| Message::Register(task, phase, Box::new(spec), kind, tx))
            .await?
    }

    /// 申请单方向的逻辑通道，不占正文名额。驱动在撤销后应释放其全部引用。
    pub async fn channel(
        &self,
        source: Source,
        direction: crate::Direction,
    ) -> Result<ChannelLease, NetworkError> {
        self.call(|tx| Message::Channel(source, direction, None, tx))
            .await?
    }

    /// 只向已验证的下载连接附加反向上传，不把过期的拨号授权用于新地址。
    pub(crate) async fn reverse_upload(
        &self,
        source: Source,
        download: &ChannelLease,
    ) -> Result<ChannelLease, NetworkError> {
        self.call(|tx| {
            Message::Channel(source, crate::Direction::Upload, Some(download.clone()), tx)
        })
        .await?
    }

    /// 由网络管理器报告当前可服务状态。离线立即撤销上传并冻结分享计时，不改手动分享意图。
    pub async fn set_online(&self, online: bool) -> Result<(), Error> {
        self.call(|tx| Message::Online(online, tx)).await
    }

    async fn call<T>(&self, message: impl FnOnce(Reply<T>) -> Message) -> Result<T, Error> {
        self.management.call(message).await
    }

    /// 取得本引擎的管理句柄。调用方可保留或克隆该句柄，不会新建任务库、调度器或限速器。
    pub fn management(&self) -> Management {
        self.management.clone()
    }

    /// 返回 HTTP 任务实际占用的绝对路径，包含重名编号。任务已删除或不是 HTTP 流时返回错误。
    pub async fn http_output(&self, id: TaskId) -> Result<std::path::PathBuf, Error> {
        self.call(|tx| Message::SingleOutput(id, Protocol::Http, tx))
            .await
    }

    /// 取得共享限速器，原地更新速率不会中断其他任务。
    pub fn bandwidth(&self) -> Bandwidth {
        self.bandwidth.clone()
    }

    /// 查询所有任务合计的在途请求、内存与窗口等待者。
    pub fn window_usage(&self) -> WindowUsage {
        self.pool.usage()
    }

    pub(crate) fn max_request_bytes(&self) -> usize {
        self.pool.max_request_bytes()
    }

    /// 查询一块磁盘的作业数、缓冲占用和高低水位状态。
    pub fn disk_usage(&self, id: DiskId) -> DiskUsage {
        self.pool.disk(id)
    }

    /// 受理命令后返回可重复等待的回执。队列饱和返回 Busy，关闭时返回 Closed。
    pub async fn submit(&self, command: Command) -> Result<Receipt, Error> {
        self.management.submit(command).await
    }

    /// 重查在途或已完成操作，记录已过期则返回 UnknownOperation。
    pub async fn operation(&self, id: OperationId) -> Result<Receipt, Error> {
        self.management.operation(id).await
    }

    /// 重试只复用同一编号、相同参数的操作。参数不同返回 Conflict，过期不重放。
    pub async fn retry(&self, id: OperationId, command: Command) -> Result<Receipt, Error> {
        self.management.retry(id, command).await
    }

    /// 列出任务实例号，按创建顺序返回。恢复后无需重新添加任务。
    pub async fn task_ids(&self) -> Result<Vec<TaskId>, Error> {
        self.management.task_ids().await
    }

    /// 查询任务与上层暂停开关，任务已经删除时返回 Missing。
    pub async fn snapshot(&self, id: TaskId) -> Result<TaskView, Error> {
        self.management.snapshot(id).await
    }

    /// 查询当前被占用的名额，不计入等待者。
    pub async fn active(&self) -> Result<Slots, Error> {
        self.management.active().await
    }

    /// 对端已能交付正文时申请名额。等待远端排队前必须释放旧名额。
    /// 暂停、删除、完成或队列饱和均返回具体错误，不发放失效的工作句柄。
    pub async fn download_ready(&self, id: TaskId) -> Result<Lease, Error> {
        self.ready(id, None).await
    }

    /// 为一个对端请求申请上传名额。仅接受已获准且已验证的半开区间。
    /// 分享暂停、请求越界或 HTTP 任务会被拒绝，发送结束需释放句柄。
    pub async fn upload_ready(&self, id: TaskId, range: Range<u64>) -> Result<Lease, Error> {
        self.ready(id, Some(range)).await
    }

    async fn ready(&self, task: TaskId, upload: Option<Range<u64>>) -> Result<Lease, Error> {
        // 等待者被丢弃时通知控制器清除失效的 oneshot，避免空占队列。
        let _wake = Release(self.changed.clone());
        self.call(|reply| {
            Message::Ready(Request {
                task,
                upload,
                reply,
            })
        })
        .await
    }

    /// 由受信任的校验层提交本轮验证回执，过期或其他引擎的句柄返回 Stale。
    pub async fn verified(&self, lease: &Lease, range: Range<u64>) -> Result<(), Error> {
        self.call(|tx| Message::Verified(lease.clone(), range, tx))
            .await
    }

    /// 同步一段经过协议验证的数据，并原子提交文件路径、摘要和恢复证据。
    /// 只接受本引擎的下载句柄。内存模式返回 Unsupported，内容变化返回 FileChanged。
    /// 在阻塞线程中持有运行句柄，即使调用方取消，暂停回执仍会等待文件使用结束。
    pub async fn checkpoint(&self, lease: &Lease, block: Checkpoint) -> Result<(), Error> {
        if lease.run.managed.is_some() {
            return Err(Error::Unsupported);
        }
        let (slots, database) = self.sync.clone().ok_or(Error::Unsupported)?;
        if !lease.belongs_to(&self.pool) {
            return Err(Error::Stale);
        }
        let (_, direction) = lease.run.validate_range(&block.range)?;
        if direction != crate::Direction::Download || lease.is_cancelled() {
            return Err(Error::Stale);
        }
        block.evidence.protocol()?;
        let permit = tokio::select! {
            p = slots.acquire_owned()=>p.map_err(|_|Error::Closed)?,
            _ = lease.cancelled()=>return Err(Error::Stale),
        };
        let guard = lease.clone();
        let synced = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            if guard.is_cancelled() {
                return Err(Error::Stale);
            }
            let result = crate::storage::with_task(guard.run.task_id(), || block.sync(&database));
            drop(guard);
            result
        })
        .await
        .map_err(|_| Error::Storage)??;
        self.call(|tx| Message::Checkpoint(lease.clone(), Box::new(synced), tx))
            .await
    }

    /// 读取按偏移排序的可靠断点。HTTP 恢复前仍须检查远端表示和强 ETag。
    pub async fn checkpoints(&self, id: TaskId) -> Result<Vec<Checkpoint>, Error> {
        self.call(|tx| Message::Checkpoints(id, tx)).await
    }

    /// 校验层确认全部内容后结束下载，保留符合策略的分享。缺片返回 NotVerified。
    pub async fn complete(&self, lease: &Lease) -> Result<(), Error> {
        if lease.run.managed.is_some() {
            return self.finish_layout(lease).await;
        }
        let checked = if let Some((slots, _)) = &self.sync {
            let permit = slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Error::Closed)?;
            let plan = self
                .call(|reply| Message::Prepare(lease.clone(), reply))
                .await?;
            let guard = lease.clone();
            let file = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                if guard.is_cancelled() {
                    return Err(Error::Stale);
                }
                let result = plan.check();
                drop(guard);
                result
            })
            .await
            .map_err(|_| Error::Storage)?;
            Some(file)
        } else {
            None
        };
        self.call(|tx| Message::Complete(lease.clone(), checked, tx))
            .await
    }

    /// 等待所有作业退出并补存统计。调用前须让驱动响应取消并释放句柄。
    /// 若末次持久化失败，返回 Storage，调用方不能将其显示为安全退出。
    pub async fn shutdown(&self) -> Result<(), Error> {
        self.call(Message::Shutdown).await
    }

    /// 请求停止准入并撤销作业。关闭后的新请求返回 Closed。调用者仍须释放作业句柄。
    pub async fn close(&self) -> Result<(), Error> {
        self.management
            .sender
            .send(Message::Close)
            .await
            .map_err(|_| Error::Closed)
    }
}
