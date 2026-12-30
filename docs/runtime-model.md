# 下载引擎 · 任务、恢复、元数据与运行时

> 任务、恢复与运行时的字段归属及当前实施范围见[任务数据归属与生命周期](task-data.md)。下文保留早期设计与实测记录。

**目标定义**　任务本身、恢复数据和元数据分别持久化。任务获准运行后按需构建会话。暂停或完成后，应用不再保留该任务的驱动、连接、候选池、定时器或完整状态副本。列表与详情读取持久化数据不会启动任务。

**验证范围**　发现会话和候选共享任务引用，Tracker 复用客户端，Peer 会话借用配置。第 5 节记录这些改动的实测结果。下文的数据分层、暂停时完整卸载驱动、恢复地址拨号和回收时限仍为目标设计。当前应用的资源配额与暂停行为见[任务级资源配额](connection-budget.md)。

## 1　四类数据与生命周期

| 数据 | 归属与主键 | 唯一职责 | 何时读取 |
|---|---|---|---|
| 任务持久化信息 | tasks、task_files，TaskId | 用户添加的任务、保存目标、文件选择、计划状态和策略 | 列表、命令、查重、调度入口 |
| 任务恢复数据 | task_resume，TaskId | 安全续传位置、协议恢复依据、历史和展示指标 | 继续时、详情查询、按需读取列表摘要 |
| 元数据 | task_metadata，metadata_id 或 task | 已验证的内容描述、哈希与文件布局依据 | 绑定文件、校验、交换、查看文件 |
| 运行时 | 活跃表，TaskId 和本次 run_id | 执行当前任务所必需的会话、资源和时钟 | 调度获取资格后逐层创建，结束时整组释放 |

### 任务信息

```rust
// 逻辑读写模型。任务级设置由任务持有，不把来源、授权路径放进共享元数据
struct TaskRecord {
    id: TaskId,
    key: TaskKey,                     // protocol, fingerprint, destination
    created_at_ms: u64,
    root: Option<PathBuf>,
    metadata_id: Option<i64>,
    layout: Option<Manifest>,         // 只在文件绑定或恢复需要时读取
    state: SavedState,
    priority: u8,
    share_policy: SharePolicy,
    manual_stop: bool,
    announce_after_complete: bool,
    trackers: Vec<TrackerSite>,       // 仅按需读取的任务级站点配置
}
enum SavedState { Pending, Paused, Completed, Removing }
struct TaskFile {
    task: TaskId,
    file_index: i64,                  // 兼容旧布局的 -1
    path: Option<PathBuf>,
    offset: u64,
    size: Option<u64>,                // HTTP 长度可能未知
    selected: bool,
}
```

按 id 读取已有 tasks.input 任务输入，不另存大块原文。任务 ID 绑定实例，删除后重加产生新 ID。稳定查重键与文件路径占用由数据库保证。保留旧布局中的文件归属、跨文件暂存、已取消选择的保留路径和分享权限。表中路径、偏移与长度沿用现有编码。应用启动只查询可调度任务的轻量标识，暂停、已完成任务不进入调度器。正在删除、需要恢复未提交文件操作的任务按存储恢复流程处理。

### 恢复数据

```rust
// 三个独立的持久化区段。逻辑聚合仅用于说明，按需读取单个区段
struct TaskResume {
    task: TaskId,
    progress: Option<ResumeProgress>,
    snapshot: Option<BtResume>,       // 按协议解码，本轮仅 BT 需要站点与候选历史
    metrics: Option<TaskMetrics>,
}
enum ResumeProgress {
    Fixed { piece_size: u32, verified: Vec<u8> }, // BT、ED2K
    Http(HttpLayout),                             // evidence 和每个区间的安全游标
}
struct BtResume {
    trackers: Vec<TrackerHistory>,
    peers: Vec<PeerEndpoint>,
}
type TrackerSiteRef = Arc<Url>;        // 按任务内完整 URL 映射到同一份配置
struct TrackerHistory {
    site: TrackerSiteRef,              // 对应任务内稳定站点，不能按显示排序回填
    announces: Vec<TrackerAnnounce>,   // V1、V2 各自保存
}
struct PeerEndpoint {
    endpoint: SocketAddr,
    history: Vec<History>,             // 每个寻址版本至多一条
}
struct History {
    swarm: Swarm,
    stats: PeerStats,                  // 来源标签、最近尝试、成功失败、下次允许时间
    transport_failures: u8,
    validation_failures: u8,
}
struct TaskMetrics {
    total_size: Option<u64>,
    selected_size: Option<u64>,
    total_done: u64,
    total_download: u128,
    total_upload: u128,
    max_download_rate: u64,
    max_upload_rate: u64,
    download_duration_ms: u64,
    share_duration_ms: u64,
    started_at_ms: Option<u64>,
    completed_at_ms: Option<u64>,
    updated_at_ms: u64,
    speed_history: Vec<SpeedSample>,
}
```

- **恢复进度。** 只有存储层确认的进度可跳过。HTTP 使用 `next`，不恢复 `written`。分片位图必须和当前布局、版本以及元数据相符。指标延迟不能影响恢复正确性。已上传配额、累计服务时长及未知长度流结束证据继续按现有存储事务维护，不能用流量统计代替。
- **站点及展示。** 现有 BtResume 中的站点配置、完成通告开关和历史允许继续按旧格式编码。上层只暴露一个有效配置值。历史按完整站点身份关联，应用只显示脱敏地址。Tracker 的实际截止用 Instant，落库用绝对毫秒。正在通告、Connecting、Connected、速率和请求窗口均不跨运行恢复。
- **历史 Peer。** 沿用最多 512 个地址与版本组合的历史上限。保留双方协议版本、地址、来源标签、成功失败和退避。私有任务不保存或回放 Peer 地址。运行期的授权、引荐、一次性打洞邀请和网络代次都不序列化。

### 元数据

```rust
enum MetadataRecord {
    Bt {
        id: i64,
        fingerprint: String,
        v1: Option<[u8; 20]>,
        v2: Option<[u8; 32]>,
        exchange: Arc<[u8]>,           // 经验证的 info 和必要片层
    },
    Ed2k {
        id: i64,
        task: TaskId,
        hashes: Vec<u8>,
    },
}
```

同一内容的 BT 元数据可复用。内容文件名、大小、哈希和隐私标志从已验证元数据解析。下载目录、选择范围、Tracker 地址与凭据只属于任务。运行时需要时才解析 Torrent。磁链解析成功后先保存校验通过的元数据，等待选文件期间可释放发现会话，继续绑定时从库读取并重新核对身份。

## 2　任务运行时

```rust
// 下列结构描述所有权边界，复用现有 Jobs、驱动和 Network，不能再创建平行任务表
struct RunKey {
    task: TaskId,
    run_id: u64,                       // 同一任务每次继续都不同
}
struct ReadyTask {
    task: TaskId,
    priority: u8,
    queued_at: Instant,
}
struct ActiveRun {
    key: RunKey,
    stop: CancellationToken,
    driver: DriverHandle,              // 唯一的驱动所有者，含退出确认
}
struct DriverContext<'a> {
    run: RunKey,
    engine: &'a EngineHandle,
    config: &'a BtConfig,
    limits: &'a Limits,
    status: watch::Sender<Status>,
}
enum BtPhase {
    Resolving,                         // 解析前的来源与临时元数据请求
    AwaitingLayout,                    // 通过任务 ID 取已验证元数据
    Transferring,                      // 分片表、校验与 Peer 请求
    Draining,                          // 冻结新工作，等待释放
}
```

`DriverHandle` 表示现有驱动句柄及其任务退出通知。借用只用于同一驱动栈内，跨异步任务边界使用共享所有权。TaskId 标识任务，run_id 区分同一任务两次启动，epoch 区分网络切换，三者不能互相替代。配置与额度只保留一份有效来源。活动运行记录仍由任务表持有，Network 持有物理资源，协议会话持有本次请求。

| 生命周期 | 创建的对象 | 释放点 |
|---|---|---|
| 引擎 | Network、全局额度、工作线程、事件游标、共享 UDP 服务 | 引擎退出。所有者消失的共享端口按原策略关闭 |
| 等待调度 | ReadyTask 和公平排队位置 | 获准、暂停或删除 |
| 一次运行 | ActiveRun、驱动、只读配置引用、取消和退出通知 | 暂停确认、完成、移除或终止 |
| 发现阶段 | Discovery Session、Tracker 和 DHT 分版本会话、可选 PEX、候选授权 | 切网、授权失效或运行结束 |
| 活动连接 | Connection、PeerLife、Reader、Writer、握手与窗口 | 驱动关闭确认，才可归还名额 |
| 在途请求 | RequestSlot、协议键、阶段截止和窗口租约 | 完成、超时、取消之一，只取走一次 |
| 查询 | TaskSummary、TaskDetails、文件、历史统计、速率曲线 | 返回后内核释放，页面按需持有 |

## 3　暂停、继续与查询

**暂停**　阻止本轮新准入和新写入，撤销等待和在途 I/O，归还窗口，关闭 Peer 读写端，移除 Tracker、DHT 查询及 PEX 注册。对共享 UDP 只撤销本轮事务和流。等待任务级存储写入到安全边界，保存进度、协议历史、指标与暂停状态。真实释放后立即通知等待者。清理驱动、候选、计划、速率采样和解析对象，最后发布暂停完成。暂停属于取消，不给 Peer 增加超时或失败。保存失败时停止网络工作，保留上个安全断点并返回错误，不能报告新进度已提交。暂停期间到来的继续命令排到这次清理完成后执行。

**恢复候选的入口。** 以现有来源策略校验历史地址，新增仅本轮有效的 Resume 来源，不向旧快照写入新的来源位。历史标签保留原值，关联真实 Tracker 或 PEX 回复时再合并。只对允许直连的公开地址重建临时授权，地址不合法、端口无效、版本不符、已撤销、只有临时引荐且无独立直连资格的条目不直接拨号。历史里不具备的授权不能补造。过期的联系信息可以失败，当前发现流程并行补充。

**继续**　读取任务和恢复数据，创建新 run_id。用公开任务已保存的 Peer 地址构建本轮临时候选，核对任务实例、哈希、寻址版本、地址策略、当前网络与退避。为合格地址签发仅限本轮的普通直连授权，优先使用有交付记录的地址，和 Tracker、DHT、PEX 的新结果按版本及地址去重。无需等待首个 Tracker 回复。不得把历史来源标签冒充实时引荐，也不能借此恢复打洞或旧授权。私有任务始终只接收当前受信 Tracker 的候选。现有 PeerPool::restore 仅恢复 retry，生产实现还需增加候选生成入口。

**查询与事件**　首屏只取轻量列表投影。task_files 提供文件名、路径和选择信息，状态、协议和进度由 tasks 和恢复摘要补齐。文件未绑定的磁链也必须出现在列表，不能依赖 task_files 内连接。按任务分页，不随文件数重复列表行。活动事件只带任务 ID、版本和变化范围。详情首开与对应任务的变化均走同一读取入口。活跃字段优先读取当前代次，未加载的历史信息按需查库。暂停、已完成直接读库，不创建运行对象。删除以显式事件表示，不能把未进入活动表当作删除。游标过期重查列表，页面切换丢弃旧结果。

```rust
// 查询投影，按需构造。详情仅在页面打开时持有
struct TaskSummary {
    id: TaskId,
    protocol: Protocol,
    name: String,
    root: Option<PathBuf>,
    created_at_ms: u64,
    state: Download,
    driver: DriverState,
    failure_kind: Option<String>,
    status_hint: Option<String>,
    total_size: Option<u64>,
    selected_size: Option<u64>,
    done: u64,
    download_rate: u64,
    upload_rate: u64,
    revision: u64,
}
enum TaskChange { Upsert(TaskId), DetailDirty(TaskId), Removed(TaskId) }
struct ChangePage {
    session: u64,
    revision: u64,
    reset: bool,
    changes: Vec<TaskChange>,
}
```

投影与现有 API 通过转换层衔接。列表仍保留原状态提示、错误类别和协议驱动状态，事件按原接口携带受影响行的摘要。速度和活动连接在运行结束后清零。历史图表、Tracker 和 Peer 按需从恢复信息读取。文件页只查目标任务的 task_files。旧记录无法独立给出名称时读取该任务输入，不为此创建驱动。

**数据一致性**　当前应用仍持有 Engine.archived、已完成任务查重键和 Changes.last。目标由数据库做历史查重、路径冲突与列表投影，事件层只保留有界游标及变更记录。替换前必须验证并发添加、删除重加、路径唯一性、任务完成提交和重启。应用不恢复做种，独立内核的主动做种模式不在本次变更范围。

## 4　连接与请求

**竞争回收**　每次新业务请求成功绑定时直接设置 `protected_until = request_at + 10s`。有真实容量竞争且 `now >= max(last_rx_or_ready + 10s, protected_until)` 才主动让位。普通空闲也尊重保护期。分段写和重传不再次更新。保护期不会延长请求自身的截止时间。因回收关连接时，全部未完成关联请求各超时一次，连接级只结算一次。主动暂停和删除直接取消。

```rust
struct Connection {
    // 应用模式清理整个会话。独立内核按原模式保留双向暂停信号
    pause: Option<watch::Sender<bool>>,
    source: Source,                       // 当前授权来源
    address: SocketAddr,                  // 计入 IP 限额
    path: Path,                           // TCP 或 µTP 等
    incoming: bool,                       // 入站标记
    capacity: usize,                      // 逻辑流容量
    cancel: CancellationToken,            // 先写入原因，再唤醒驱动
    peer: Option<Arc<Mutex<PeerLife>>>,   // 新增，仅托管 Peer 持有
}

struct PeerLife {
    epoch: u64,
    ready_at: Instant,
    last_rx: Option<Instant>,
    protected_until: Instant,
    idle_at: Instant,
    next_request_id: u64,
    phase: ConnectionPhase,
}
enum ConnectionPhase { Ready, Closing { at: Instant, reason: CloseReason } }
enum ReclaimCause { Pressure, Idle, Protocol }
enum CloseReason { Reclaimed(ReclaimCause), Cancelled, Completed, TransportError }
struct CloseGuard {
    net: Network,
    epoch: u64,
    connection: ConnectionId,
}
struct RequestSlot<K> {
    id: u64,
    key: K,
    phase: RequestPhase,
}
enum RequestPhase {
    Bound,
    Writing { deadline: Instant },
    InFlight { sent_at: Instant, deadline: Instant },
}
```

**准入字段**　Network 增加一份共享巡查信号。State.blocked 只含真实容量等待，等待守卫退出时移除。静态时间参数为竞争 10 秒、请求保护 10 秒、常规巡查 5 秒，建议的回收后冷却为 15 秒。

```rust
struct ReclaimRuntime {
    demand_changed: Notify,               // 唤醒唯一巡查任务，重新计算缺口
    capacity_changed: watch::Sender<()>,  // 真实释放后唤醒容量等待者
    stop: CancellationToken,              // 引擎关闭
}

// 新增 · 只登记当前确实受限的候选，不占连接位
struct CapacityWait {
    task: TaskId,                         // 需求归属
    epoch: u64,                           // 网络代次
    source: Option<Source>,               // 有来源的候选需重验
    purpose: Purpose,                     // 申请用途
    address: Option<SocketAddr>,          // 已知实际地址时检查 IP 限制
    incoming: bool,                       // 入站限制
    valid_until: Option<Instant>,         // 资格或邀请到期
    cancel: CancellationToken,            // 候选失效或调用方退出
}
enum Purpose { BtPeer, Tracker, Other }

// 新增 · 等待方持有，结束时删除对应 blocked 项
struct WaitGuard {
    net: Network,
    id: WaitId,
    changes: watch::Receiver<()>,         // 第一次检查容量前订阅
}
```

**字段落点**　连接级的额度、代次、收包和保护截止只保留一份。所有已绑定请求由当前会话的槽位共同持有。分片把键和计时放进 RequestSlot，窗口租约随读写所有者转移。哈希证明、元数据和打洞沿用各自的协议匹配键。应用暂停后取消原先跨暂停停靠的逻辑，仍保留半帧中断、撤权和安全清理。


## 5　内存优化验证

修改前为 `7d4ba37`，两版使用 Rust 1.101.0、aarch64-apple-darwin、同一组依赖和 dev 构建参数。下表是编译器报告的类型本体大小，单位为字节。不含容器容量、共享分配、套接字和文件缓存。各行有包含关系，不能求和。

| 类型 | 修改前 | 修改后 | 调整 |
|---|---:|---:|---|
| 任务驱动 Driver | 1376 | 1096 | 内嵌的发现会话缩小 |
| 任务归属 Owner | 296 | 16 | 每个联合发现会话共享一份任务或磁链句柄 |
| 发现 Session | 368 | 88 | 跨发现来源复用 Owner |
| 发现 Driver 枚举 | 376 | 96 | 最大变体随 DHT 会话缩小 |
| 候选 Peer | 400 | 120 | 独立保存地址和授权，复用任务句柄 |
| 单来源 Grant | 120 | 80 | 打洞邀请和一次性消费标记一起共享 |
| 候选调度 Peers | 504 | 344 | 借用同一轮 Limits |
| Tracker Plan | 336 | 280 | 共享客户端配置和 TLS 连接器 |
| Tracker Session | 608 | 272 | 复用 Owner 和 Client |
| Tracker Request | 336 | 64 | 由 Owner 取得引擎和任务标识，复用 Client |
| DHT Session | 376 | 96 | 复用 Owner |
| PEX Session | 264 | 32 | 复用文件任务引用 |
| 正文 Peer Session | 632 | 568 | 借用会话入口的 Config |

**候选列表实测**　回环 Tracker 给一个磁链任务返回 406 个不同地址，每个地址一份普通授权。分别独立编译两版，连续三次获取并释放 `discovery.peers()` 返回的列表，容量均为 512。测试线程在释放列表时记录的堆分配从 1,219 块降到 407 块，字节数从 306,300 降到 93,920，减少 69.3%。共享后每个候选省去任务指纹、目标路径的字符串副本。

仅统计这一份列表释放时交还给分配器的字节。共享任务和客户端此时仍由会话持有，进程常驻内存、下载吞吐量需另测。测量工具只用于测试副本。

**验证结果**　Cargo 默认工作区测试通过 921 项，0 失败，按配置忽略 10 项。macOS 通用原生库通过 34 项冒烟测试和 5 项设备测试。三 Peer 回环验证了扩展握手等待、元数据大小检查和暂停释放连接。完整卸载暂停任务和已完成任务索引的调整不在本次范围内。

## 6　落地验收

1. 冷启动大量已完成和暂停任务，只读列表，活动表、Peer 池和驱动数不随历史条数增长。查重、路径冲突、重复删除仍正确。
2. 半帧、上传、磁盘等待、打洞或建连时暂停，所有属于本次运行的请求、窗口、连接、等待者、测速和定时任务都退出。其他任务的共享端口不受影响。
3. 暂停结束后读取文件与详情，不复活驱动。切网、删除重加、同一任务快速暂停再继续时，旧 run_id 不能提交新进度或清理新连接。
4. 公开任务恢复，在 Tracker 无响应时优先尝试已保存且合格的地址。V1/V2、退避、无效地址、私有任务和失效邀请分别验证。
5. 模拟落库失败与进程异常退出。未提交的部分允许重下，已校验且提交的完整块不得丢失，指标不能越过真实恢复点。
6. 并发绑定 20 个请求仅更新最新保护期。请求自身截止、主动暂停、竞争回收三种路径分别只结算一次。

## 7　各类 Session 的目标字段

以下按模块展开同名 Session。第 5 节的共享与借用改动已实现。原 Session.parked 的跨暂停保活语义移除，停止令牌跟随本次运行。旧的分片和证明起止时间统一收进 RequestSlot。此节描述最终接口布局，具体生命周期与借用仍需实现验证。

```rust
// discovery。每个活跃 BT 任务一个。Owner 共享已验证任务或待解析磁链
enum Owner { Task(Arc<Task>), Magnet(Arc<MagnetTask>) }
enum Source { Explicit(Swarm), Tracker(Swarm), Dht(Swarm), Pex, Resume(Swarm) }
struct DiscoverySession {
    owner: Owner,
    local: [u8; 20],
    channels: BTreeMap<Source, Driver>, // 分版本启用 Tracker、DHT，另有一个 PEX
    active: Active,                    // 合并多个来源时的拨号占位
    explicit: Option<(u64, CancellationToken)>,
    resume: Option<CancellationToken>, // 历史候选本轮有效，退出时撤销
}
struct Peer {
    owner: Owner,
    swarm: Swarm,
    address: SocketAddr,
    epoch: u64,
    local: [u8; 20],
    grants: Vec<Grant>,
    activity: Option<Arc<Activity>>,
    active: Option<Active>,
}
struct Grant {
    invitation: Option<Arc<Invitation>>,
    source: Source,                    // 增加 Resume(Swarm)，只表示当前校验后的候选
    remote: Option<[u8; 20]>,
    until: Option<Instant>,
    session: CancellationToken,
    referral: Option<CancellationToken>,
    allow: PeerPolicy,
}
```

```rust
// Tracker。每个有效 Swarm 独立的调度状态
struct Client(Arc<ClientConfig>);
struct TrackerSession {
    registration: Registration,
    candidates: Vec<Peer>,
    client: Client,
    owner: Owner,
    swarm: Swarm,
    hash: [u8; 20],
    key: u32,
    epoch: u64,
    grant: CancellationToken,
    closed: bool,
    plan: Arc<Plan>,
    options: watch::Receiver<Options>,
    sites: Vec<Site>,
    private_order: Vec<usize>,
    active: Option<usize>,
    queue: BTreeSet<(Instant, usize)>,
    flights: Mutex<Flights>,
    mode: Mode,
}
struct Site {
    url: Arc<Url>,
    schedule: Arc<Mutex<TrackerAnnounce>>,
    next: Instant,
    id: Option<Vec<u8>>,
    started: bool,
    completed: bool,
    pending: Option<Event>,
    disabled: bool,
}
struct TrackerRequest {
    index: usize,
    owner: Owner,
    url: Arc<Url>,
    id: Option<Vec<u8>>,
    client: Client,
}
```

单次通告时限在执行器中随调用传递。会话收到回复后更新站点调度状态。请求只持有共享的任务和客户端引用及发包所需的站点字段。保留已发送 started、completed、站点 Tracker ID、V1/V2 和私有站点切换语义。运行时使用单调时钟计算下一次通告时间。

```rust
// DHT 与 PEX。节点及共享端口由引擎持有
struct DhtSession {
    node: Node,
    owner: Owner,
    swarm: Swarm,
    target: Id,
    grant: CancellationToken,
    next: Instant,
    failures: u8,
    awaiting_share: bool,
    candidates: Vec<Peer>,
}
struct PexSession {
    task: Arc<Task>,
    core: Arc<Core>,
    changed: watch::Receiver<()>,
}
```

```rust
// 每条已建立的正文 Peer 连接，接收端仍由驱动独占
struct PeerSession<'a> {
    clock: &'a Clock,
    stop: CancellationToken,
    progress: &'a Progress,            // 本地阻塞和传输进度，不再独立关闭普通空闲连接
    cancelled: Cancelled,              // 处理迟到的块和证明
    pex: Option<pex::Channel>,
    extensions: Option<Extensions>,
    mode: Mode,
    swarm: Swarm,
    task: &'a Task,
    config: &'a Config,
    link: Link,                        // 通过连接 ID 共用 PeerLife
    writer: Writer,
    uploads: upload::Queue,
    proofs: mpsc::Sender<proof_upload::Job>,
    asking: Option<RequestSlot<Query>>,
    remote: Bits,
    published: usize,
    changes: watch::Receiver<()>,
    availability: watch::Receiver<()>,
    interested: bool,
    peer_interested: bool,
    choked: bool,
    peer_choked: bool,
    requested: bool,
    cursor: usize,
    piece: Option<Arc<Reservation>>,
    depth: usize,
}
struct PendingBlock {
    slot: RequestSlot<Block>,
    window: Option<RequestLease>,      // 读正文时转移给接收方，严禁重复释放
}
```

分片继续由 Piece 维护 `pending: Vec<PendingBlock>`，连接上不再维护第二张请求表。其他短期槽位继续归元数据、证明、PEX 或上传队列所有。布尔字段分别表达双向兴趣、阻塞、请求历史等独立语义，不能合并成一维状态。

## 8　与上一版的衔接

本版替代旧稿中应用暂停仍保留连接、恢复只显示 Peer 历史这两条规则。取消和静默回收仍有不同结果。握手、身份校验、私有任务、版本区分、传输退避与全局准入约束保持有效。新一轮恢复不能复用旧进程的 Instant、Sender、socket、请求编号、一次性票据或连接计数。
