# 轻取自研 Rust 内核 · 需求与验收

HTTP(S)、BitTorrent 和 ED2K 共用任务调度、连接管理、动态限速和持久化。仓库根目录是唯一的 [Cargo 工作区](Cargo.toml)。正式库独立实现三种协议，libtorrent 仅供可选的互通测试使用。

协议资料见 [BitTorrent 通信协议与事件字典](docs/bt-protocol.md)。日志规划见 [Tracker 收发报文日志设计（草案）](docs/bt-tracker-logs.md)。

## 构建与接入

在仓库根目录使用 Rust stable 构建。默认构建和测试覆盖三个包。

```sh
cargo build --locked --release
cargo test --locked
```

| 包 | 入口 | 职责 |
|---|---|---|
| `download-kernel` | [src/](src/lib.rs) | 三种协议、任务调度、资源管理与存储 |
| `download-kernel-native` | [native/](native/src/lib.rs) | 启停、端口、HTTP 业务接口、WebSocket 通知和 Iroh 设备互联 |
| `download-protocol` | [协议](protocol/engine.proto) | Flutter、Rust 和测试客户端共用的 Protobuf 定义 |
| `download-windows-sparse` | [windows-sparse/](windows-sparse/src/lib.rs) | Windows 专用依赖，隔离文件控制调用，内核继续禁止 unsafe |

[Flutter 接入说明](native/README.md)包含启动参数、命令回执和本地打包方法。GitHub Actions 提供独立的[手动测试](.github/workflows/test.yml)和[手动构建发布](.github/workflows/build.yml)。建议先测试同一提交。构建流程不等待测试结果，默认只上传调试产物。选择 all 并勾选发布后，五个平台的九份原生库全部打包并通过产物检查才发布完整的 `kernel-v*` 正式版。

## 已确认的产品行为

- 三协议都按需竞争共享下载令牌。BT 和 ED2K 也按需竞争上传令牌。没有预切给协议的速率份额。显式设置的协议上限只限制该协议。
- 三协议的链接按规范化后的地址和首次请求的保存位置判重。等价编码的地址复用同一任务。不同地址即使指向相同内容也独立建档，重名时只给顶层文件或目录编号。
- HTTP 不分享。BT 和 ED2K 从首个获准且已验证的完整分片开始分享，完成后继续。**默认持续分享，无时长或倍率限制**。配置后按策略停止。全局上传限速对持续分享同样生效。
- 3 倍以累计有效上传正文除以所选有效内容大小计算，包含下载过程中的上传。只有下载完成后才判断自动停止。达到目标只停分享，保留已完成文件。普通继续不会撤销手动停止分享的选择。
- **首版包含 BT v1、纯 v2、混合种子和 MSE/PE**。使用率数据用于观察互通效果。发布前需要通过下列 B1–B5 测试，不能以只支持混合种子的 v1 部分代替完整 v2。
- 原生路径和未来自有 Rust 协调服务分开管理。仅允许双方支持并授权的节点协助连通。首版先预留客户端接口与模拟服务，公网部署和数据中继单独决策。
- **ED2K SecureIdent 默认关闭**。显式启用才创建并使用专用身份。首版只实现 v1，未协商或验证失败仍按普通 Peer 处理。旧客户端积分算法、历史密钥导入与专用扩展不进入内核。

### API 5 任务管理

- **接入**　参见[本机、NAS 和设备互联联调](docs/gateway.md)。三个无参 FFI 入口负责启动、读取端口和停止。
- **添加**　Flutter 向 `POST /api/{clientId}/tasks/add` 发送 `link` 和绝对目录 `directory`。本地种子先预览，确认时重新提交原件、请求摘要、指纹、保存目录和文件选择。Rust 保存[任务输入](native/src/api/tasks/input.rs)、用户意图与实际路径，Flutter 不另存来源或添加、删除待办。
- **重复添加**　BT 按完整的 v1 或 v2 InfoHash 识别相同内容。同一保存目录且已有清单时保留任务号、进度和暂停意图，导入种子时按最后一次有效选择更新文件。导入种子补齐尚无清单的磁链时换实例。更换目录时保留旧输出，用新实例建档并复核可复用的交界片。公开磁链不能覆盖私有种子。HTTP 与 ED2K 沿用来源及目标位置判重。重复添加只合并明确提交的设置。
- **恢复**　启动时加载已提交的任务快照，待调度时再检查输出并恢复驱动。启用 `start_offline` 时先等待宿主允许上线。重启无需再提交链接或种子，进程退出前尚未完成的命令不会被重放。
- **刷新**　收到 WebSocket 的 `ready` 或 `changed` 后用 `POST /api/{clientId}/tasks/changes` 读取变化。首次或游标失效时使用 `POST /api/{clientId}/tasks/list`，增量只查询变动实例的 `POST /api/{clientId}/tasks/inspect`。返回对象就更新，成功返回 `null` 才移除。管理操作的变更立即通知，进度首次合并 100 毫秒，连续变化约每 500 毫秒通知一次。空闲时 Flutter 不轮询。
- **命令**　`POST /api/{clientId}/commands` 单次请求等待最终回执。失败时 `code` 非零。`Resume` 完成表示允许调度，远端传输在后台继续。`POST /api/{clientId}/operations` 仅供诊断。
- **删除**　先停止作业并排空资源。`Remove` 保留用户文件，`Purge` 按登记的清单清理受管输出和自建空目录。两者都清理该实例的内部跨文件片缓存与恢复数据，保留共享 BT 元数据及用户种子原件。换目录建档有独立的缓存复用规则。

[原生管理协议](native/README.md#管理协议)列出字段、操作号和事件同步顺序。[任务生命周期实施与验收](docs/task-lifecycle-implementation.md)记录调度、恢复与清理边界。[架构审查与第一批治理](docs/architecture-review.md)记录模块职责、依赖和回归条件。

## 每批实施前的上游问题复核

开工前复查[上游问题与回归测试](docs/upstream-regressions.md)和相关协议的既有调研，核对上游 issue、版本记录及修复代码。把适用的失败条件写成可验证的行为约束，随实现补回归测试。验收时更新对应条目的依据、测试和未覆盖范围。尚未复现的报告单独标明。

## M0 · 公共内核

编号用于追踪依赖和验收。勾选只表示本行描述的范围已通过，后续批次有独立的集成条件。

| 编号 | 状态 | 依赖 | 交付与验收 |
| --- | --- | --- | --- |
| K1 | [x] | 无 | 已知长度单资源的内存任务控制。重复添加保留意图，暂停取消两方向，旧句柄退出后恢复。删除中禁止重加，删除后重加换实例，迟到回执不能改进度 |
| K2 | [x] | K1 | 受信校验层提交已验证且获准的范围。合并乱序、相邻、重复区间，拒绝越界读取。HTTP 无上传。下载完成不打断有效上传。手动停分享、持续分享、指定倍率及完成即停分别测试 |
| K3 | [x] | K1 | 三路下载、两路上传共用一个限速器。按需竞争、同权任务轮转、按协议显式封顶、双向合计上限、短写退款、取消、低速与热更新。模拟 I/O 及内存双工流验证 |
| K4 | [x] | K1–K3 | 按目标串行的控制器、操作编号、取消与收尾回执、全局及协议暂停、任务优先级、活动下载和上传名额。等待远端排队不占下载名额。三协议模拟驱动验证暂停后立即继续、删除中重试和迟到回执 |
| K5 | [x] | K3–K4 | 任务带权 DRR、任务与 Peer 可选上限、独立控制消息预算、在途请求和内存窗口。模拟慢磁盘、低速和大量连接混跑，其他任务可推进，连接倍增不能提高任务权重 |
| K6 | [x] | K1、K4 | 独立数据库、持久化实例号、会话内命令去重、文件清单、断点及分享策略。重启从数据库恢复进度，调度时检查文件是否存在，手动停止分享不丢失。崩溃前未同步的字节不能记为可恢复 |
| K7 | [x] | K2、K5、K6 | 已验证内容与分享授权分开存储，支持未知长度、零长、多文件选择、填充和短片。异步磁盘读写、校验、按缺失文件修正进度、分享时长、保留文件与清理文件两种删除。分享读取与删除不得互相越过 |
| K8 | [x] | K4、K6、K7 | 分离管理查询与命令，存储等待期间返回无关任务快照。共享内容校验和实例组装，验证单槽查询、异常中止、恢复及默认分享意图 |
| N1 | [x] | K4、K5 | 连接池、入站和拨号额度、代理、协议作用域内的 Peer 去重、通道引用、网络版本和路由回退。模拟直连失败、授权协助成功、撤销、服务离线。失败只淘汰对应路径 |

## M1 · 三协议最小双向互通

| 编号 | 状态 | 依赖 | 最小纵向用例 |
| --- | --- | --- | --- |
| H1 | [x] | K4–K7、N1 | 自研 HTTP 请求调度与响应处理。受控 HTTP/HTTPS 单源下载，未知长度、重定向、暂停续传和服务器忽略 Range。版本改变时不得将新旧正文拼接 |
| B1 | [x] | K4–K7、N1 | 自研 bencode、v1 元数据、TCP Peer Wire、位图、请求、取消和上传。指定对端在下载中及完成后能读取正确片，跨文件片不能泄露未授权数据 |
| E1 | [x] | K4–K7、N1 | ED2K 链接、TCP 帧、握手、哈希集、分片状态、排队收发、压缩及大文件偏移。用整片倍数、空片哈希、坏片、半包和断线恢复测试双向传输 |
| T1 | [x] | H1、B1、E1 | 三个下载同时进行，另外两个节点分别请求 BT、ED2K 的已验证数据。混跑中热改限速、暂停、恢复和删除，实测上下行及内存上限，收尾后无残留许可或可访问的已撤销内容 |

## M2 · 首版必须完成

| 编号 | 状态 | 依赖 | 发布验收 |
| --- | --- | --- | --- |
| H2 | [x] | H1 | 不同 URL 独立建档，文件重名自动编号。同一 URL 动态分段、强验证器、HTTP/2 流控。校验 200/206/416 和同一连接多任务隔离 |
| B2 | [x] | B1、K7 | 纯 v2 的 SHA-256 完整标识、文件树、对齐、16 KiB 叶块、piece layers 校验、哈希请求与证明收发。拒绝错误根和错误证明，验证单文件选择、上传及重启后的进度恢复 |
| B3 | [x] | B1、B2 | 混合种子双标识、布局一致性、握手升级及两套网络联合取数。拒绝不一致布局，断点独立保留两套证据，禁止以 v1 成功标记 v2 完成 |
| B4 | [x] | B1、N1 | MSE/PE 入站与出站。允许、强制、禁用策略分别测试，普通握手、MSE 后明文及 RC4 与参考客户端互通。握手超时有限重试，强制模式禁止回退。每条连接只统计一次协商结果 |
| B5 | [x] | B2–B4 | v1/v2/混合磁力、元数据、Tracker、DHT、标准 PEX、µTP 与隐私限制。纯 btmh 从零开始找源到做种，v2 寻址截断值不得替代完整身份。私有资源不经公共发现或自有会合 |
| E2 | [x] | E1、N1 | Server、Kad2 来源查找和发布、SX、TCP/UDP 回调、队列重询、Buddy、混淆和可选 SecureIdent v1。分别关闭 Server 和 Kad2 验证独立找源。测试双 Low ID 失败的明确信息 |
| E2.1 | [x] | E1、N1 | ED2K Server 全局直连、登录、状态、保活与重拨。验证零 ID、退避、控制预算、暂停和网络授权撤销 |
| E2.2 | [x] | E2.1 | 已登录 Server 的 TCP 查源和文件发布，按任务授权、按文件去重。验证限频、重连、部分文件、大文件和过期来源隔离 |
| E2.3.1 | [x] | E2.1、N1 | Kad2 IPv4 UDP 节点、引导、路由表和迭代节点查找。验证无 Server 引导、控制预算、候选验证、暂停与换网 |
| E2.3.2 | [x] | E2.3.1、E2.2 | Kad2 直连来源查询、发布和有界索引。验证实际入站握手、来源授权、限频、撤销和关闭 Server 后的独立下载 |
| E2.3.3 | [x] | E2.3.2 | Kad UDP 混淆与接收方校验、独立 TCP/UDP 可达性探测。验证未知状态、超时、网络变化、伪造回复和冷启动 |
| E2.4 | [x] | E2.3.3、E1 | 独立 SX2、基础 SX1、三渠道直连去重、TCP 排队与断线后的客户端 UDP 重询。验证限频、任务撤销、协议暂停和分享授权 |
| E2.5 | [x] | E2.4、N1 | Low ID 路径管理与 Server 回调，保留原始服务器、用户与各路径授权。验证双 Low ID、迟到回连和单路径失败不影响其他路径 |
| E2.6 | [x] | E2.3.3、E2.5 | 标准 Direct UDP Callback 与 Kad Buddy 客户端回调。按来源分别保留用户、路径与授权，验证过期、重复回连、路径回退与资源释放 |
| E2.7.1 | [x] | E2.6 | ED2K Peer TCP 混淆，含入站、出站、来源选择、回调、暂停及强制模式禁止明文降级 |
| E2.7.2 | [x] | E2.7.1 | ED2K Server 协议混淆、登录能力与扩展查源。分别验证强制模式、取消与失败隔离 |
| E2.8 | [x] | E2.7.2 | 可选 SecureIdent v1 本机互通，验证稳定身份、识别失败及信用隔离 |
| A1 | [ ] | K4、K6 | 新管理接口和 App 独立试用入口，任务列表、连接与分享详情、配置持久化、控制回执和限速诊断。默认无限分享不能被旧界面默认 3 倍静默覆盖 |
| A1.1 | [x] | K8、T1 | Rust 任务库、管理快照、分层限速和版本控制，分享计时与配置重启恢复 |
| A1.2 | [x] | A1.1、H2、B5、E2 | 应用运行时组装、来源和发现配置、驱动调度与重启恢复 |
| A1.2.1 | [x] | A1.1、H2 | HTTP 应用运行时、自动调度、重试、重新绑定和回环续传 |
| A1.2.2 | [x] | A1.2.1、B5 | BT 来源、元数据、Peer 调度、完成后持续分享及重启恢复 |
| A1.2.3 | [x] | A1.2.1、E2 | ED2K 来源、排队重询、回调、持续分享与重启恢复 |
| A1.2.4 | [x] | A1.2.2、A1.2.3 | 三协议应用调度混跑，复核发现开关、恢复冲突和服务收尾 |
| A1.3.1 | [x] | A1.2 | [独立原生宿主](native/README.md)、三协议管理接口、回执、跨重启恢复与 Dart FFI 本机联测 |
| A1.3 | [ ] | A1.3.1 | Flutter 接入 API 5，验收任务变更同步、跨重启恢复和应用目录边界 |
| T2 | [ ] | T1、H2、B5、E2、A1 | 本机与独立参考客户端互通，按平台做构建、断网、重启、空间不足、读写并发和长时间混跑。核对数据完整性、来源成功率、CPU、内存和限速误差后再决定切换 |

**M3 扩展**保留 BT 公网 NAT 验收、ED2K 扩展打洞、可选 Rust 协调服务、可选中继和 AICH 局部修复。公网服务的部署预算与授权方式、已有任务如何切换新引擎留到对应阶段讨论。首版代码不自动迁移或清理现有用户文件。

## K8 管理入口与持久化等待

每个运行实例只创建一个 [EngineHandle](src/controller/handle.rs)。HTTP、BT、ED2K 驱动使用它的克隆。管理端使用 `handle.management()` 返回的 [Management](src/controller/management.rs)。这个句柄支持提交命令、查询回执、按原编号重试、列出任务、查询单个任务和活动名额。它不提供数据库、正文传输或协议连接接口。现有 EngineHandle 管理方法仍然可用。独立的 `Engine::default()` 会新建任务表和带宽状态，只适合需要自己驱动状态机的场景。

```rust
use download_kernel::{EngineHandle, Error, TaskId, controller::{Command, Target, TaskView}};

pub async fn pause_task(handle: &EngineHandle, id: TaskId) -> Result<TaskView, Error> {
    let manager = handle.management();
    let receipt = manager.submit(Command::Pause(Target::Task(id))).await?;
    receipt.wait().await?;
    manager.snapshot(id).await
}
```

- 查询和命令各有容量为 `queue_capacity` 的有界队列，跨队列没有先后保证。即使先发出变更请求，随后的查询也可能读到变更前的状态。需要观察某次变更的最终结果时，等待该操作的回执。命令队列及回执都在内存中，状态写入完成后发布结果。存储阻塞时后续写命令仍需排队。
- [控制器](src/controller/worker/queries.rs)等待事务时继续处理稳定状态的查询。已改动且尚未提交的任务、相关暂停范围和增删中的编号列表，在本次数据库调用退出后重新读取。等待者共享唤醒信号。查询方超时取消不会撤销已受理命令。控制器异常退出会关闭查询通道。
- [任务值类型](src/model.rs)、[运行许可](src/task/run.rs)和[内容身份及校验证据](src/integrity/mod.rs)分别维护。旧的 `storage::Evidence` 与 `ed2k::Publication` 导入路径保持可用。限速规则随内核配置保存。
- [故障注入](tests/persistence.rs)验证慢存储期间的查询、命令受理和重启。[单槽测试](src/controller/worker/queries/tests.rs)覆盖事务等待、无关任务、协议暂停和异常退出。详见[架构审查](docs/architecture-review.md)和[上游依据](docs/upstream-regressions.md#k8-管理查询与持久化等待)。

## A1.1 应用任务库与管理接口

在 Tokio 运行时调用 `EngineHandle::open_trial(config, app_data)`，传入已存在的应用私有目录绝对路径。应用入口使用 [application/db/tasks.sqlite3](src/storage/trial.rs)，Flutter 日志放在 `application/logs/`。下载文件使用用户授权的保存位置，新的 BT 跨文件片保存在 `application/.parts/`。不同用户应使用各自的私有目录。任务输入可能包含敏感地址，请保护数据库和目录权限。

应用入口仅在固定路径识别出旧引擎 v1–v4 的版本、三张表及外键后，才在独占事务中替换旧表，不导入旧任务。未知或冲突的结构、被占用的数据库、目录或数据库符号链接均拒绝打开，Unix 还拒绝数据库硬链接。独立试用目录、其他文件和原下载内容均保留。直接指定数据库路径的 `EngineHandle::open` 不执行旧表替换。

- [任务与会话](src/controller/management.rs)通过 `list()` 读取按创建顺序排列的任务，`snapshot(id)` 读取单项。`session()` 在空任务库也能查询暂停开关、名额、窗口、网络与控制流量。列表不展开文件路径、链接或对端地址。全量列表需排序，频繁刷新单个任务时只读该项。
- **分享**　BT、ED2K 新任务默认 `SharePolicy::Unlimited`。指定三倍使用 `Command::Policy(id, SharePolicy::Ratio(3.try_into().unwrap()))`。手动停传另用 `Command::Sharing(id, false)`，从 `task.manual_stop` 读取。普通继续、改限速、改并发都不能撤销停传。HTTP 固定为 `Share::Unsupported`。
- [连接与限速](src/controller/diagnostics.rs)通过 `connections(id)` 查看双向合并的连接。`traffic(id, direction, None)` 列出总量、方向、协议和任务四层，指定 `Some(connection)` 时再核对当前任务通道并包含对应的 Peer 约束。连接失效返回 `Stale`。HTTP 没有 Peer 层和上传正文。
- 每层包括当前限制、保存的配置及版本、已传输字节、预扣、归还和排队数。先查 `blocked()`，再看 `rate_ceiling()`，后者只取各层数值上限的最小值。协议之间继续按需竞争。空桶等待不会被报告成手动禁止。

```rust
use download_kernel::{Error, Limit, Management, Scope, controller::Command};

pub async fn change_limit(manager: &Management, scope: Scope, limit: Limit) -> Result<(), Error> {
    let expected = manager.limit(scope).await?.saved.map(|rule| rule.revision);
    let receipt = manager.submit(Command::SetLimit { scope, expected, limit }).await?;
    receipt.wait().await?;
    Ok(())
}
```

交互式编辑在打开表单时读取版本，提交时携带原值。首次设置用 `None`，冲突返回 `Conflict`，重新显示当前值。显式解除限速仍保留版本。控制器在配置与版本提交后发布回执，重启从空桶开始，不恢复排队、余额、用量或 Peer 编号。任务删除时清理对应设置。驱动层 `Bandwidth::set_limit` 只影响本次运行，临时覆盖可在 `current` 和 `saved` 中区分。

[管理回归](tests/persistence/management.rs)覆盖旧库隔离、版本冲突与事务失败。[上游复核](docs/upstream-regressions.md#a11-配置与限速诊断)列出更新遗漏和计时问题。

## A1.2.1 HTTP 应用运行时

[Runtime::open_trial](src/runtime/mod.rs)负责打开应用任务库、配置网络策略、共享限速器与控制报文预算，启动一个调度循环。调用方提供控制器参数、允许访问的目标、HTTP 客户端、并发任务上限和[重试参数](src/runtime/retry.rs)。同一个任务库只开一次。HTTP(S)、BT 和 ED2K 共用这一入口。

下文的 `Runtime` 接口供 Rust 驱动组装使用。原生 API 5 由 [Rust 管理层](native/src/api/tasks/input.rs)从数据库取回任务输入并调用各协议的恢复方法。Flutter 只需按[管理协议](native/README.md#管理协议)提交用户操作。

```rust
use download_kernel::{
    http::HttpError, runtime::{HttpTask, Runtime}, transfer::DiskId,
};
use std::path::PathBuf;

pub async fn start_http(
    runtime: &Runtime, url: &str, path: PathBuf, disk: DiskId,
) -> Result<HttpTask, HttpError> {
    runtime.add_http(url, path, disk, false).await
}
```

- `HttpTask::id()` 是任务实例号，`state()` 和 `wait_for(...)` 观察调度状态。释放观察者不撤销工作。用 `runtime.management()` 发出暂停、继续、删除等命令并等待回执。命令成功表示控制器处理完成，驱动是否已经启动另查状态。退出时等待 `runtime.shutdown().await`。
- 创建任务前先解析期望路径的父目录。相同规范化地址和期望路径复用原任务，重复添加不会解除暂停或重置失败次数。不同地址分别创建任务，重名时编号，用 `runtime.http_output(id)` 取得实际路径。重复绑定同一任务时必须沿用本次运行的磁盘编号。
- 驱动尚未绑定的任务可能处于 `AwaitingSource`。Rust 管理层读取已保存的 URL，调用 `runtime.restore_http(id, url, disk)` 核对地址与实例，保留暂停意图。已完成的 HTTP 任务无需再次绑定，未再调度时保留原进度，即使本地文件已删除。任务库不保存本轮重试次数、定时器和临时失败。
- [调度循环](src/runtime/dispatch.rs)在管理变更、网络变化、驱动结束和退避到期时重新判断。优先级高的任务先启动，同优先级按创建顺序。并发受 `http_jobs` 和下载名额上限约束，实际传输仍要申请网络、窗口和正文额度。显式禁止时不启动新工作。由 `runtime.set_online(false)` 报告离线，恢复在线后自动重调度。暂停、离线和禁止期间冻结待重试的剩余时间。
- 只有 GET 的暂时故障进入有限重试，包括连接失败、中断、超时和 HTTP 408、429、500、502、503、504。`max_retries` 不包含首次请求，零表示不自动重试故障。资源暂缺和网络路径冷却不扣次数。退避从 `initial_delay` 开始逐次翻倍，最多 `max_delay`。并行分片收到 `Retry-After` 后停止本轮并同步已有进度，之前其他片的断流不会覆盖该响应。有效的 `Retry-After` 指定更长等待时按其执行，超过上限则保留错误并停止。每次尝试有独立总时限。显式 `retry_http(id)` 只允许重新启动失败任务，不能跳过正在等待的退避。
- 续传仍核对远端表示及断点范围。地址策略、证书、无效区间、存储错误与永久拒绝均不自动重试。回归见 [HTTP 运行时](tests/http/runtime.rs)、[HTTP/2](tests/http/multiplex.rs) 和[上游记录](docs/upstream-regressions.md#a121-http-自动调度与恢复)。

## A1.2.2 BT 应用运行时

[Runtime::add_bt](src/runtime/bittorrent/mod.rs) 接收来源、`Arc<BtConfig>` 和首次暂停意图。任务的暂停、优先级、分享策略与删除均使用同一 `Management`。通过 `BtTask::state()`、`wait_for(...)` 或 `runtime.bt_state(id)` 查询调度阶段。实际连接、传输速率、校验量和分享倍率以管理快照为准。观察者释放后任务继续运行。

| 入口 | 宿主提供 | 内核行为 |
| --- | --- | --- |
| `BtSource::Torrent` | 可信种子与按文件顺序授权的 `Vec<Entry>` | 按原有布局规则建档。调度时检查已登记文件是否存在。文件已存在且不属于原任务时拒绝覆盖 |
| `BtSource::PublicMagnet` | 明确批准公开发现的磁力链接和绝对目录 | 先查源并验证元数据及必要的 v2 片层，进入 `AwaitingLayout`。读取并保管 `task.metainfo()` 后调用 `task.bind_files(entries)`。布局有误可重新提交，期间不创建下载文件 |
| `BtSource::BoundMagnet` | 原磁力链接、目录、之前保存的最小种子和原文件授权 | 仅用于 `restore_bt`。复核任务实例、原地址摘要、完整内容身份和布局，继续原来的下载或分享 |

```rust
use download_kernel::{
    bt::{BtError, Torrent}, runtime::{BtConfig, BtSource, BtTask, Runtime}, storage::Entry,
};
use std::sync::Arc;

pub async fn start_torrent(
    runtime: &Runtime, config: Arc<BtConfig>, torrent: Torrent, entries: Vec<Entry>,
) -> Result<BtTask, BtError> {
    runtime.add_bt(BtSource::Torrent { torrent, entries }, config, false).await
}
```

- [调度和恢复](src/runtime/bittorrent/driver.rs)按任务实例运行。同一运行期重复绑定须复用同一个配置 `Arc`，不会改变已有授权。原生管理层根据已保存的种子导入请求或磁链、元数据和当前文件选择构造 `BtSource`，调用 `restore_bt(id, source, config)`。原件丢失不妨碍恢复。未绑定的磁链在取得元数据后由 Rust [自动准备文件](native/src/api/tasks/imports.rs)。删除后的旧实例不会通过恢复重建。
- 公开任务至少指定 Tracker 或 DHT。混合种子按可用版本分别查找。私有资源只接受可信种子及其受信 Tracker，混合私有种子沿用单个 v1 通告会话，握手允许升级。磁力中的直接地址和文件名不会自动变成授权。PEX 仅在公开任务绑定文件后启用。
- 使用同一个 `Arc<BtDht>` 或 `Arc<BtUtp>` 在引擎内共享[端口](src/runtime/bittorrent/ports.rs)。未配置时使用 TCP。`BtUtp::new` 只用 µTP。`BtUtp::after_tcp` 先用 TCP 获取元数据或传输正文，建连被拒绝、超时或不可达时，在同一网络和剩余时限内按需绑定共享端口，再用 µTP 尝试一次。`BtUtp::after_tcp_dual_stack` 按目标地址族选择独立的 IPv4 或 IPv6 端口，两族共享连接和带宽限制。两次拨号各自检查授权和资源额度。MSE 策略沿用 `connection.encryption`。换网时调用 `network_changed()`，离线时调用 `set_online(false)`。应用负责提供真实可达的通告端口。默认不监听 TCP 入站。
- 主动调用 [`runtime.listen_bt(listener, config.clone(), allow)`](src/runtime/inbound.rs) 可以向同一配置实例下正在下载或做种的公开任务分派 TCP 连接。明文和 MSE 使用同一批候选。v1 与 v2 按握手标识选取任务，歧义、私有种子和未绑定文件的磁力任务都不接入。同一引擎的 TCP 和 µTP 共用入站上限及单 IP 限额。
- [`runtime.listen_bt_utp(config.clone()).await`](src/runtime/inbound.rs) 在 `config.utp` 的共享 UDP 端口启动入站。仅配置出站不会接收新会话。可对 `BtUtp::after_tcp` 指定 `.prefer_port(port)`，优先绑定通告端口，被占用时仅出站回退到原配置地址。查询 `runtime.bt_utp_addr().await` 可取得接收入站的实际地址，双栈优先返回 IPv4，其次返回 IPv6。协议暂停时停止应答 SYN 并撤销等待握手的连接。离线或换网后旧端口及在途会话失效，恢复在线时重新绑定。
- [托管连接](src/bt/session/lifecycle.rs)在暂停时停止发现、拨号和正文传输，归还窗口及选片权。已握手的文件传输连接可保留到 `connection.idle_timeout`，对端断开、资源紧张、换网、禁网或删除会提前回收。有效正文收发、暂停或恢复会重置空闲计时，控制帧不会。继续时复用存活连接，所有暂停范围解除后才恢复传输。直接调用底层 `task.connect` 或 `task.accept` 的会话仍随暂停退出。
- [发现等待](src/bt/discovery/session/live.rs)按来源保留在途请求。[Peer 调度](src/runtime/bittorrent/peers.rs)按版本和地址去重，解析期每个任务最多并行向 19 个节点尝试获取元数据，正文期继续服从共享连接、下载和上传名额以及动态令牌。[到期队列](src/runtime/bittorrent/peers/schedule.rs)在限时会合邀请和直连候选之间轮流分配名额。Tracker、DHT、PEX 和显式地址共用直连队列，同一地址合并来源后保留排队位置和已有退避。
- Peer 连接失败、中断及下载超时共用一个计数，每次增加 10 秒，最长 30 分钟。数据校验、身份及协议错误独立计数，每次增加 60 秒，最长 2 小时。握手成功保留计数，取得有效元数据或通过整片校验后清零。内建 BT 路径只做短暂冷却，暂停和本机资源不足不增加失败次数。
- [选片](src/bt/pieces.rs)每个 Peer 同时领取一片。校验提交成功后保留完成标记，继续领取下一片。下载或校验失败时，未提交的片立即回到待选集合，失败的 Peer 按原因退避。退避结束后仍可领取同一片，无需记录每片的历次领取者。
- 来源失败可用 `task.last_error()` 查看。若出现 `Failed`，修正来源后可通过 `restore_bt` 重新授权。
- `Seeding` 表示完成后可继续分享，`Completed` 表示下载已完成且分享停止或无可分享片。达到倍率时立即通知发现会话，停止新增拨号。退出时所有任务并行收尾，每个任务最多用一秒尝试向已启动的 Tracker 通告停止，远端不一定收到。见[应用回环](tests/bt/runtime.rs)、[重启与传输](tests/bt/runtime/transfer.rs)和[上游问题复核](docs/upstream-regressions.md#a122-bt-通告与分享调度)。

## A1.2.3 ED2K 应用运行时

[Runtime::add_ed2k](src/runtime/edonkey/mod.rs) 接收已解析的链接、明确授权的绝对输出路径、`Arc<Ed2kConfig>` 和首次暂停意图。任务按规范化链接摘要和请求路径判重，协议验证使用文件大小与哈希。同一任务再次添加须沿用原配置 `Arc`。链接中的名称和来源提示本身不授予路径或拨号权限。

```rust
use download_kernel::{
    ed2k::{Ed2kError, Link}, runtime::{Ed2kConfig, Ed2kTask, Runtime},
};
use std::{path::PathBuf, sync::Arc};

pub async fn start_ed2k(
    runtime: &Runtime, config: Arc<Ed2kConfig>, uri: &str, output: PathBuf,
) -> Result<Ed2kTask, Ed2kError> {
    runtime.add_ed2k(Link::parse(uri)?, output, config, false).await
}
```

| 配置或入口 | 行为 |
| --- | --- |
| `connection`、`allow`、`direct` | 传入本机身份、监听端口、磁盘和 Peer 策略。最多指定 256 个直连地址，实际使用时仍复核地址。只传空列表也可通过已授权的发现服务下载 |
| `server`、`kad` | 按任务选择启用的渠道。启用 Server 的任务复用同一个 `Arc<Ed2kServer>`。运行时统一登录、保活和重拨，任务调用 `Server::discover` 登记查源。相同文件合并查询，各任务按自己的策略筛选 Peer。Kad 节点仍共用同一个 `Arc<Ed2kKad>`，本机身份、端口和混淆能力须一致。可以用 `task.server_state()` 查看登录、Low ID 和重试原因 |
| `exchange`、`udp_reask` | 显式启用同文件来源交换或断线后的 UDP 队列重询。保留排位不会自动获得重拨权。TCP 仍连接时沿用会话重询，断线后核实当前来源、排位时钟和 UDP 授权。UDP 超时后按 TCP 时钟重试 |
| `incoming` | 可选的下载回连交付函数。发出 Server 或 Kad 请求后才向宿主要一条未读 Hello 的 TCP 连接。Kad 需要已有可达性证据。不同回调路径独立退避。与共享监听二选一，两者都未配置时跳过下载回调 |
| [`runtime.listen_ed2k(listener, config.clone()).await`](src/runtime/inbound.rs) | 在添加或恢复任务之前注册，监听端口须与通告端口一致。同一配置实例共享 TCP 端口。先核对本轮 Server 或 Kad 回连邀请，普通连接按首个文件请求匹配唯一的下载或分享任务。只有匹配的回连能用预留名额建立会话 |
| `task.accept(stream)`、`task.serve_callback(path)` | 宿主为选定的任务交付普通上传连接，或明确等待一次 `Path::ServerCallback`、`Path::UdpCallback` 上传邀请。每项服务同时只接收一个等待者。超时由 `session_timeout` 约束。内核不会根据无文件标识的邀请猜测任务 |

- 用 `Management` 提交暂停、继续、删除、修改限速和分享策略。通过 `task.state()`、`task.wait_for(...)`、`runtime.ed2k_state(id)` 观察驱动。下载阶段的实际连接与排位可查 `task.peers()` 和 `task.queue_positions()`。单条路径出错可查 `task.last_error()`，其他有效路径仍可推进。
- 驱动处于 `AwaitingSource` 时，Rust 管理层从实例输入取得链接和请求路径，调用 `restore_ed2k(id, link, output, config)` 核对原编号、路径和布局。实际调度时检查输出。任务已删除或路径冲突时拒绝恢复。保留暂停意图与分享策略。
- `Sharing` 表示完成后仍可分享，默认不限时长或倍率。达到分享目标或停止分享后进入 `Completed`。下载过程中也可以分享已验证且获准的片。观察者释放不会停止任务。使用共享监听时仍需宿主提供绑定好的套接字并配置正的入站额度。`runtime.shutdown()` 关闭监听并回收在途连接。
- 同一运行时最多推进 10 个 ED2K 下载任务，查源和等待远端排队计入这 10 个名额。后续任务处于 `Queued`。暂停、离线、阻塞、移除或转入分享后归还名额。实际传输仍受引擎下载和网络预算约束。
- 见[调度循环](src/runtime/edonkey/driver.rs)、[来源与回调](src/runtime/edonkey/peers.rs)、[任务服务](src/runtime/edonkey/services.rs)、[应用回环与重启](tests/ed2k/runtime.rs)及[上游问题复核](docs/upstream-regressions.md#a123-ed2k-查源与回调调度)。

## A1.2.4 三协议应用调度

同一个 [Runtime](src/runtime/mod.rs) 管理三种任务。应用通过 `add_*`、`restore_*` 和 `management()` 操作，驱动按当前任务、网络和带宽状态启动。[混跑测试](tests/mixed/runtime.rs)在应用入口创建任务，使用回环对端核对实际请求、连接和文件。

- **带宽与分享**　[三路下载](tests/mixed/runtime/traffic.rs)先共用一个总桶。只收紧 HTTP 任务限速后，BT 和 ED2K 可用剩余额度完成下载并开始分享。总桶同时约束两个上传和 HTTP 下载，按实际正文计费。测试将分享倍率改成 1，两个任务各上传 16 KiB 后停止。默认仍持续分享。最终下载 48 KiB、上传 32 KiB，合计 80 KiB，无未归还许可。
- **任务与连接**　暂停 BT、删除 ED2K、全局暂停后，等待令牌的路数从 3 依次降到 2、1、0。全局继续只恢复 HTTP。另将连接上限设成 2，BT 和 ED2K 占满时 HTTP 等待。暂停 ED2K 后 HTTP 获得名额，BT 的连接编号不变。
- **恢复与换网**　[重启恢复](tests/mixed/runtime/lifecycle.rs)逐一拒绝跨协议任务号和冲突的来源配置，保留暂停、限速与分享策略。换网后驱动重新建连。若 HTTP 在解析与登记之间换网，旧地址失效后重新解析和授权，不扣失败重试次数。策略明确拒绝的地址不会拨号。
- **发现与退出**　[禁用 P2P](tests/mixed/runtime/discovery.rs)时 BT 和 ED2K 保持阻塞，HTTP 可继续。调用 `shutdown().await` 后，各协议并行收尾。慢 Tracker 的停止通告不会拖住其他协议的连接。若分享刚停止且 Tracker 尚未回复在途的 `stopped`，退出时[不再发起第二轮](tests/bt/runtime.rs)。正常返回后，即使仍持有配置和任务观察者，也可立即重新绑定 DHT、µTP 和 Kad 端口。

执行 `cargo test --offline --locked --test mixed -- runtime::` 可单独复核这 10 项。另用 `cargo test --offline --locked --test bt -- runtime::shutdown_during_pending_stop` 验证停止通告与退出重叠。参见[上游问题与本机复核](docs/upstream-regressions.md#a124-三协议应用调度)。Flutter 试用接入和跨平台长时间验收分别归入 A1.3 和 T2。

## 驱动接入顺序

1. 运行时组装层在 Tokio 运行时调用 [EngineHandle::open](src/controller/handle.rs) 打开独立任务库。仅使用内存时调用 `EngineHandle::start`。调用方提供并发、消息队列、回执历史和资源窗口上限。控制器独占[任务状态](src/task.rs)。变更调用 `submit` 获得 `Receipt`，区分受理、收尾和终态。仅在当前进程内可用操作号查询，或携相同参数调用 `retry`。已过期的编号拒绝重放。
2. 按下文 N1 约定取得通道。远端能够提供正文时才申请 `download_ready`。同一任务的多个来源共用下载名额。分享通过 `upload_ready` 申请已获准的区间，每个对端请求占一个上传名额。远端排队时释放名额。降低上限只限制新准入。全局、协议、任务的暂停开关各自独立。
3. 使用 `ChannelLease::bind` 将正文名额与通道关联，自动绑定同协议的稳定来源编号。离线模拟也可使用 `Lease::with_peer`。调用 [reserve 或 try_reserve](src/transfer/mod.rs) 一次取得区间、请求名额、内存和磁盘作业许可。传入单调时钟截止时间。超过单次允许大小的区间要拆开申请，同一任务的未释放下载区间不能重叠。显式 `Blocked` 禁止新请求和上传预读。发请求或开始预读前用 `check_start` 复核。
4. 下载时在连接可读后调用 `RequestLease::transfer`。托管文件上传先调用 `read_upload`，连接可写时调用 `UploadBuffer::send`。闭包执行一次非阻塞 I/O，遵守获批长度。按实际字节推进区间，短写或失败归还未使用的令牌。传输结束释放在途请求名额，磁盘作业持有 `RequestLease` 到缓冲不再使用。取消或截止后，协议驱动须终止该请求的收发并释放句柄。控制器等最后一个引用退出才完成暂停或删除。
5. `Command::AddLayout` 创建托管文件。通过 `write` 写盘、`verify_unit` 提交完整单元，完成时调用 `complete`。驱动收到取消后应先释放句柄再等命令终态。
6. 退出时让工作方响应取消并释放全部句柄。调用 `shutdown` 确认补存结果，随后等待启动时返回的 `JoinHandle`。只需发送关闭请求时可用 `close`。

## 调度规则

- [名额调度](src/controller/scheduler.rs) 按优先级和已等待轮数准入。上传在请求边界轮换任务。队列、窗口等待者和已完成回执历史分别有界。
- [正文限速](src/bandwidth.rs) 同时检查双向合计、方向、协议、任务和 Peer 上限。Peer 以协议与来源编号共同标识，跨任务共享显式上限。应用取消上限并结清在途许可后，释放对应 Peer 桶。
- [带权轮转](src/bandwidth/queue.rs) 只在有竞争时生效。同一方向每个任务只有一个位置，按实际字节扣减。优先级从 0 开始，权重为优先级加 1。基础轮长最多 16 KiB，低速时缩小到约 10 ms 的可用量，最小 1 字节。单连接在下一次发放前可接续同一运行的未用轮长，不保留带宽。单任务可以用满当前可用额度。
- [控制报文](src/bandwidth/control.rs) 需要按上下行分别调用 `set_control` 设置预算。未配置时拒绝提交。仅用于能一次完整提交的报文，同时检查消息数、字节数和单条大小。正文与控制分别计量。
- [资源窗口](src/transfer/pool.rs) 全局按请求和字节计量，任务另限请求数，各磁盘独立计作业数和字节水位。高水位暂停该盘新作业，到低水位再开放。全局内存耗尽时所有磁盘都要等待。请求、缓冲与作业分开释放。受托管的读写在磁盘访问结束前保留窗口，上传缓存还会持有窗口到释放为止。

## K6 持久化约定

[SQLite 任务库 v9](src/storage/schema.sql) 使用五张业务表。每个数据库由一个控制器独占。应用入口使用 `application/db/tasks.sqlite3`，底层 `EngineHandle::open` 也可以指定父目录已存在的绝对路径。

| 表 | 保存内容 |
| --- | --- |
| `tasks` | 实例状态、任务输入、BT 导入请求和原始 Tracker 分组、元数据关联、独占目录登记 |
| `task_files` | 真实文件的编号、逻辑偏移、大小、实际路径和选择状态。未分配路径时留空，填充不占编号 |
| `task_metadata` | 以完整 InfoHash 共享的 BT 交换材料，以及按任务保存的 ED2K 分片哈希集 |
| `task_resume` | 每个实例至多一行，`snapshot` 为协议快照，`progress` 为可靠进度，`metrics` 为统计。按列独立更新 |
| `config` | 内核命名空间及编号预留上限、全局设置、限速和应用配置。任务级限速随实例删除 |

[操作回执](src/controller/operation.rs)只在本次运行中有效。内核预留操作编号，重启后可能跳号。创建任务时，任务状态、首次输入、文件清单、元数据关联和已复核的可复用片在同一事务提交。重启后按任务号、原请求或列表核对结果。未提交的命令和返回值、连接、运行许可及令牌余额均不恢复。

[可靠进度](src/storage/progress.rs)按协议恢复。BT 和 ED2K 有对应元数据时使用位图，HTTP 保存同一资源各个固定分片的已刷盘位置，各片可分别续传。[统计](src/controller/metrics.rs)按任务采样，异常退出可能丢失最近的增量，调度不能用累计流量推断已完成的片。详见[任务加载与数据库](docs/task-loading.md#5-数据库与归属)。

[迁移](src/storage/database/migration.rs)在一个独占事务中将本内核的 v7、v8 升级到 v9。保留已提交任务、来源、托管进度及 BT 站点快照。旧底层非托管单文件保留路径，独立断点不再恢复。旧命令、回执及暂存记录不导入。更早的旧引擎仅由[应用入口](src/storage/trial.rs)按固定位置和结构识别处理。

## K7 文件布局和分享

HTTP、BT、ED2K 的用户输出经由 [OwnedFile::create](src/storage/layout.rs) 创建，从 0 字节开始按偏移写入。定位本身不增加长度，写到文件末尾之外才扩展。逻辑长度、物理占用和已验证进度彼此独立。恢复时沿用已有文件，避免重新分配或截断已验证内容。

| 平台 | 写入和降级方式 | 官方依据 |
| --- | --- | --- |
| Windows | 在新建的同步句柄上调用一次 `FSCTL_SET_SPARSE`。请求失败时记录警告，继续在原句柄上正常初始化文件。同步断点用可写句柄。BT 与其他平台共用写句柄缓存。 | [稀疏属性](https://learn.microsoft.com/en-us/windows/win32/api/winioctl/ni-winioctl-fsctl_set_sparse)、[同步权限](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers) |
| macOS | 直接定位并写入，APFS 可保留整块空洞，其他卷可能补零并分配实际空间。 | [Apple 文件系统指南](https://developer.apple.com/library/archive/documentation/FileManagement/Conceptual/FileSystemProgrammingGuide/PerformanceTips/PerformanceTips.html) |
| iOS | 对已授权的普通文件使用相同的按偏移写入流程，卷能力由系统处理。 | [Apple 卷的稀疏文件能力](https://developer.apple.com/documentation/foundation/urlresourcevalues/volumesupportssparsefiles) |
| Linux | 使用常规定位和写入，文件系统决定实际分配方式，无需调用打孔或预分配接口。 | [lseek(2)](https://man7.org/linux/man-pages/man2/lseek.2.html)、[write(2)](https://man7.org/linux/man-pages/man2/write.2.html) |
| Android | 使用有读写权限且可随机访问的普通文件路径。外置卷可能实际分配空洞。管道、只读授权和裸 `content://` 地址无法作为随机写入路径。 | [Android 文件系统支持](https://source.android.com/docs/core/architecture/android-kernel-file-system-support)、[ContentResolver](https://developer.android.com/reference/android/content/ContentResolver) |

Unix 上父目录的 `fsync` 返回 `Unsupported` 或 `EINVAL` 时记录警告并跳过该次目录同步。此时断电后新目录项的持久性取决于文件系统。实际文件的写入、同步和校验仍须成功，空间不足、只读、权限问题或设备错误会保留失败结果。短写不增加本次请求的进度。详见 [Linux fsync](https://man7.org/linux/man-pages/man2/fsync.2.html)、[Apple fsync](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html) 和[存储诊断](native/README.md#存储诊断)。

新布局将 [BT 交界片](docs/bt-parts.md)存入私有目录，每片一个文件。显式指定任务库时，`.parts` 放在数据库同级。旧库已登记的单体整片文件继续按原位置读取。

`Command::AddLayout` 需要持久化模式。驱动必须先验证协议元数据并将每个选中的真实文件映射到用户允许的绝对路径，父目录须存在。内核按已登记的绝对路径判重，独占创建新文件。不同绝对路径即使硬链接到同一个文件也分别登记。HTTP 的 `Stream` 和 ED2K 单文件遇到重名自动编号。API 5 在 BT 建档前按完整文件树决定顶层名称，底层直接提交的 BT 布局遇到重复路径报冲突。若进程在创建文件与提交清单之间退出，可能留下未认领的空文件，重试时沿用上述重名规则。

| [布局](src/storage/layout.rs) | 存储和计量 | 分享 |
| --- | --- | --- |
| `Files` 或 `Torrent` 中的 `Selected` | 选中的输出文件。允许零长度，进度、完成判断和倍率只计算这些文件的有效字节 | 由 `share` 逐文件授权。HTTP 始终禁止分享 |
| `Torrent` 中的 `Skip(length)` | 保留未选文件的逻辑区间，不创建该文件。只有与已选文件同片时才下载相应字节 | 触及该区间的整片禁止分享 |
| `Torrent` 的 [整片文件](docs/bt-parts.md) | 与已选文件相交且覆盖多个真实文件的 Piece 完整保存在任务的 `.parts`。全选时也保留，额外副本不计进度 | 全片获授权后从同一条记录读取，禁止从多个输出拼接 |
| `Files` 中的 `Private` | 底层布局自行指定的私有存储，种子接口不接受此项 | 触及该区间的整片禁止分享 |
| `Padding` | BT 虚拟零字节，参与哈希，不生成用户文件，不计进度。若属于跨文件片，在整片记录内补零 | 不单独授权，不计上传正文 |
| `Stream` | HTTP 建档时长度未知。确认版本与长度后按片顺序写入，各片独立保存断点。无法续传的响应顺序写入，完成前仅报告 `written`。完整收尾后通过 `complete` 确认长度 | 禁止分享 |

- [写盘](src/controller/disk.rs) 使用半开逻辑区间。三个协议都通过 `write_chunk` 写入，完整窗口也可使用 `write`。同一任务的多个连接可以并行接收，各次写入按偏移串行使用[共享文件句柄](src/storage/managed/writers.rs)。每个活跃下载任务最多缓存 8 个写句柄，随下载名额释放。等待本任务写入期间不占用全局磁盘并发名额。
- 受信校验层提供 `Unit` 的完整范围和协议证据。BT v1 校验 SHA-1，v2 校验片根，混合片同时校验两者。ED2K 校验分片 MD4。通过校验并提交后才能计入可靠进度。已封存的单元拒绝覆盖，重复提交相同单元可重试。
- [进度和授权](src/task/content.rs) 分开维护。`size` 表示协议逻辑大小，`selected_size` 区分未知和零长。`written`、`verified`、`recoverable`、`shareable` 分别统计已写入、已验证、可恢复和获得分享授权的选中内容。跨文件片只要含未授权的真实字节就不能上传整片。
- [进度恢复](src/controller/worker/prepare.rs) 在开始或继续下载时，按普通输出和私有交界片是否存在修正完成位图。传输中不监测文件长度、修改时间或内容变化。上传按已授权区间读取，若用户修改或替换同名文件，可能分享修改后的字节。
- [分享时长](src/task/service.rs) 使用单调时钟。默认无限制，`SharePolicy::Seconds` 按完成后实际可提供分享的累计秒数停止。全局、协议和任务暂停、手动停分享、离线、撤权、禁止上传正文及进程停机均不计时。上传名额降为零后已有上传可收尾，无在途上传时停止计时。普通限速、下载受限或单个 Peer 受限不停止计时。网络管理器用 `set_online` 更新状态。服务时间和上传量一起保存，异常退出可能丢失上次提交后的增量。
- [任务移除](src/controller/worker/commands.rs) 会先排空连接和在途读写。两种用户删除均清理新布局的内部片缓存。`Remove` 保留用户输出，`Purge` 还按清单逐项尝试清理选中文件、仍受管的历史取消项及旧布局登记的整片文件。同路径换入的普通文件也可能被删除。仅移除已登记的自建空目录，不跟随链接或递归删除。用户文件清理失败会记录日志并继续，内部缓存或数据库操作失败可返回错误。重启不重放清理。

## N1 连接与来源管理

`network.usage().occupied` 返回连接准入使用的总占用，涵盖在途尝试、待处理入站、活动连接和正在退出的连接等。匹配回调的入站复用预留额度，不能直接累加各分类。`streams` 是逻辑通道数，`sources` 是来源登记数。临时入站来源随最后一份通道释放，普通来源按有效期清理。到期记录在相关表下次访问时回收。详见[资源和连接验收](docs/upstream-regressions.md#资源和连接验收)。

网络层只保留本次运行的状态。重启不恢复地址、旧邀请、尝试或传输句柄。连接和流的许可与正文名额、字节令牌分别申请。

1. 通过 `EngineHandle::network()` 取得本引擎共享的 [Network](src/network/mod.rs)。先调用 `configure(Limits, Policy)`。调用方明确给定连接、入站、回调预留、拨号速率、并发、来源、流、协商及探测上限和超时。未初始化时拒绝准入。默认策略允许原生路径，关闭服务协助，不提供中继。
2. 开始发现前读取 `epoch()`，用 `register_source(task, spec)` 提交本轮来源。HTTP 的域名、端口、TLS 与凭据按作用域隔离。BT 的连接绑定种子上下文。ED2K 的 Low ID 保留服务器上下文，同一节点同时只为一个任务申请下载通道。[来源目录](src/network/directory.rs) 只按同协议的已验证身份合并 Peer。未验证的候选使用任务内的临时编号。
3. 用 `channel(source, direction)` 取得单方向使用权。调用 `ChannelLease::connect` 先复用可用连接或加入相同上下文的拨号，再按 [路由策略](src/network/planner.rs) 尝试 TCP、BT µTP 或 ED2K 回调。每秒次数使用滑动窗口。达到容量时返回 `Capacity`，驱动应换来源或等待资源释放。只有超时或不可达才让对应路径按 `Limits.retry` 固定冷却，Native 默认 3 秒。内建 BT 路径冷却最长 10 秒。业务层独立计算[线性退避](src/backoff.rs)，路径冷却期间不消耗 HTTP 重试次数。配置强制代理时只准经指定代理拨 TCP，禁止直接入站和协助绕行。
4. 入站握手前调用 `Network::inbound`，只有匹配本轮 ED2K 在途回调编号才能使用预留容量。驱动验证身份和原协议握手后用 `Incoming::accept` 接入。[连接池](src/network/pool.rs) 接受先完成验证的通道，取消重复尝试。驱动按连接编号保管实际传输，必须遵守截止时间、关闭通知和控制消息预算。
5. 正文就绪后按方向取名额，调用 `channel.bind(lease)`，再走共享资源窗口和限速器。通道授权不授予任何文件读取权限。暂停、删除及关闭会等待对应使用者释放全部引用和已取消的尝试退出。最后一个使用者离开后关闭物理连接。停止分享只撤销上传方向。
6. 网络切换调用 `network_changed()`，断网及恢复调用 `set_online`。代理变更自动递增版本。旧版本来源、邀请、在途结果均失效。`sources`、`tasks`、`connections`、`stats` 和 `usage` 提供不同维度的快照。`suspend` 暂停节点，`disconnect` 断开物理连接，`revoke_assistance` 撤销本任务的协助。

[协调接口](src/network/types.rs) 由应用显式注入 `RendezvousProvider`。只有原生地址缺失、不可达或超时，并且授权、策略、期限和预算都通过，才允许配对。HTTP、私有资源、对端拒绝、凭据或内容错误、远端排队、本地限速均不触发配对。协商完成后释放信令，数据通道还需核对预期节点和原协议上下文。票据引用在当前运行内去重，签发、验证和跨进程防重放由未来认证服务负责。

## H1 单源 HTTP 和 HTTPS

1. 使用带持久化库的 `EngineHandle::open`，按 N1 配置网络，调用 `bandwidth().set_control` 设置上下行控制消息预算。应用提供 [http::Config](src/http/mod.rs)，选择请求窗口大小、重定向上限、空闲超时和访问策略。窗口大小必须同时满足内存上限与单盘高水位。策略先审核 URL，再审核 DNS 返回的每个候选地址，实际拨号只使用获准的地址。重定向会重复审核。
2. `Client::new(config)` 使用 WebPKI 根证书。`Client::with_trusted_roots(config, certificates)` 以指定的 DER 根证书替换默认信任集。两者都核验证书链和主机名。拒绝 URL 中的用户凭据和 HTTPS 降级。HTTP(S) 目前只支持直连。配置强制代理时在 DNS 查询前退出。
3. `client.add(&handle, url, absolute_path, paused).await` 返回任务号。父目录须存在，输出文件由内核独占创建。任务键按规范化后的原始请求地址计算 SHA-256 摘要。通过 API 5 新建时，Rust 另将恢复所需的地址写入任务输入。调度方调用 `client.run(&handle, id, url, disk, deadline).await` 启动一次传输，传入磁盘编号和 Tokio 单调截止时间。暂停与删除使用控制器命令并等待回执。继续或重启后，调度方用同一地址、任务号和新截止时间再次调用 `run`。调用方负责一般失败后的重试。
4. [连接驱动](src/http/connect.rs) 申请网络通道，HTTPS 通过 rustls 建立 TLS。HTTP/1.1 每次请求独占连接并发送 `Connection: close`。两个版本都只请求未压缩的表示。发出 GET 前先预留首个区间、在途请求、内存和磁盘窗口。等待响应头时不占下载名额。响应头到齐后归还预留窗口，再按响应确定的实际区间调度正文，避免占着窗口等待名额。头部上限为 32 KiB，协议预读缓冲区为 8 KiB。[响应解析器](src/http/wire.rs) 接受固定长度、[分块传输](https://www.rfc-editor.org/rfc/rfc9112.html#section-7.1) 和连接关闭定界，拒绝冲突的长度声明。头部和分块元数据走控制预算。[正文](src/http/body.rs) 申请请求、内存及磁盘窗口，数据就绪后逐次竞争共享下载令牌，再将已获准的字节移入写盘缓冲。
5. 最终 URL 摘要匹配、总长度已知、强 ETag 一致且已有分片断点时，发送 `Range` 和 [`If-Range`](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.5)。单流模式下 `206` 必须覆盖整个剩余区间，且总长度、强 ETag 和声明的正文长度均须匹配。`200` 先在事务中作废旧断点，提交成功后才截断文件。`416` 允许一次无条件重取。无法证明版本一致时从零开始。最后一个块须等响应正常结束并确认最终长度后才计入完成。

## H2 同一 URL 并行分段与 HTTP/2

**任务身份与落盘。** `client.add` 使用规范化后的原始 URL 摘要和期望路径识别重复添加。查询参数属于地址，片段标识符（`#` 及其后内容）参与任务判重，发送 HTTP 请求时会移除。两个地址即使重定向到同一最终 URL、ETag 相等或最终内容相同，也分别建立任务、文件和断点。重复添加同一任务会保留原暂停状态和已分配的文件名。调用方保留用户最初选择的路径，用 `handle.http_output(id).await?` 获取实际路径，展示或打开文件时使用实际路径。

[存储层](src/storage/layout.rs) 先查登记表，再独占创建。目标已占用时依次尝试 `movie (1).mp4`、`movie (2).mp4`。删除只处理任务实际登记路径上的普通文件。[命名测试](tests/http/names.rs) 覆盖并发建档、原文件移走后重启、删除及相同内容的地址隔离。

**分片和请求。** App 的[原生配置](native/src/config.rs)为每个 HTTP 任务启用最多 10 个独立请求。低层 `Client::new` 默认单流，可用 `with_parallelism` 指定上限。任务只占一个下载名额。并发数还受连接、请求、内存、磁盘预算限制。

1. 第一次用 Range 探测，App 请求前 64 KiB。只有 `206` 能确认区间、总长及[强 ETag](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8.1) 时才启用多片。探测正文写到第一片，后续请求从已提交位置接着下载。缺少强验证器时改发一次普通 GET。直接返回 `200` 时使用该响应顺序下载。
2. [固定分片](src/http/piece.rs)数量为文件字节数除以 1 MiB 向下取整，最少 1 片，最多为配置上限且不超过 10。余数均摊到靠前的片。各片用文件内的绝对位置表示，满足 `start <= next <= written <= end`，区间不含 `end`。后续请求针对最终 URL，带上 `If-Range`，每个请求从 `next` 下载到片尾。完成的片不会再被调度。
3. [接收正文](src/http/body.rs)时，每读一批就按偏移写入共享文件，成功后更新 `written`。同一片累积 512 KiB、响应正常结束、网络失败、任务暂停或运行时正常退出时同步尾部。同步期间暂停读取该连接。只有同步成功才推进本片的 `next` 并提交到 `task_resume.progress`。最后一段还须确认响应正常结束。进程异常退出后，各片从已提交位置恢复，未确认的尾部可能重下。
4. [并发下载](src/http/ranges.rs)时，各片独立落盘，末片先完成也不会把中间空洞计入进度。某片断线后其他请求可以继续，重试时只取未完成区间。返回完整 `200` 时先停止其他区间，等待已启动的写入结束，再作废断点并从头写。收到 `416` 最多再尝试一次无条件 GET。区间或强 ETag 不一致的 `206` 会被拒绝。

**连接和限速。** HTTPS 通过 ALPN 协商 HTTP/2 或 HTTP/1.1，明文只用 HTTP/1.1。两个版本均为每个请求单独建立连接，重定向和重试也会重新建连。HTTP/1.1 发送 `Connection: close`。[HTTP/2 驱动](src/http/mux.rs)随请求释放，仅在等待响应头或读取正文时驱动连接。流接收窗口最大 16 KiB，按获批字节返还接收额度。系统套接字和协议库仍可能暂存字节，这些字节不计入写入进度。

[正文读取](src/http/exchange.rs)与 BT、ED2K 共用限速器。正文只计量一次，控制预算按解压后的字段列表估算。启动前已禁用流量时拒绝启动，运行期间禁用则等待解禁、撤销或截止时间。[分片测试](tests/http/pieces.rs)和 [HTTP/2 测试](tests/http/multiplex.rs)通过本机服务核对独立连接、乱序落盘、限速、暂停、版本切换及重启续传。

## B1 指定对端的 BT v1

1. 按 N1 设置资源上限，和 H1 共用同一 `EngineHandle`、任务库及控制消息预算。用 [Torrent::parse](src/bt/meta.rs) 读取完整种子。[bencode 解码器](src/bt/bencode.rs) 检查字典键顺序、重复键、十进制表示和尾随数据。上限为 16 MiB 输入、48 层嵌套和 262144 个值。[BEP 3](https://www.bittorrent.org/beps/bep_0003.html) 握手使用原始 `info` 字典字节的 SHA-1，内核用同一字节范围的 SHA-256 隔离任务。纯 v2 和混合种子的处理分别见 B2、B3。
2. 按 `torrent.files()` 顺序提供 `Vec<Entry>`。选中的文件传 `Selected`，给出父目录已存在的绝对路径。未选文件传 `Skip(length)`，至少选中一个真实文件。种子提供的文件名只用于展示和选择，禁止符号链接。按 [BEP 47](https://www.bittorrent.org/beps/bep_0047.html) 处理以 `attr=p` 标识的片尾填充，映射到 `Padding`。单段填充最多 64 MiB。调用 [torrent.add(&handle, entries, paused)](src/bt/pieces.rs) 得到任务。该底层入口重启时由调用方重新提供种子对象和相同映射。API 5 导入从数据库取回元数据和布局，不读取种子原件。重复添加保留原暂停意图及当前文件选择。显式传入分享倍率时更新倍率。仅选零长文件或仅缺完成回执时可调用 `task.finish_if_ready()`。通过 `Command::SelectBt { task, expected, outputs }` 改选，按非填充文件顺序提供绝对路径或 `None`。后续恢复使用改选后的映射。
3. 用 [bt::Config](src/bt/mod.rs) 指定本地 Peer ID、可选预期对端 ID、磁盘编号和空闲超时。调用 [task.connect(address, config, deadline)](src/bt/connect.rs) 连接已批准的地址，或用 `task.accept(stream, config, deadline)` 接管已筛选的入站连接。截止时间使用 Tokio 单调时钟。每个 TCP 会话独占套接字，握手拒绝错误种子、自连接和预期 ID 不符的对端。Peer ID 不能用作经过认证的身份。私有种子按 [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 限制来源，B1 禁止手工连接。B5.2 仅允许使用当前受信 Tracker 的出站候选。
4. [会话](src/bt/session.rs) 处理位图、HAVE、兴趣、阻塞、请求、取消和保活接收。每条连接同时只领取一片。片内的请求窗口初始为 2，按响应时间调整到 1～32 个块，每个块最多 16 KiB，按窗口和文件边界进一步缩小。响应按请求位置匹配，每次读取后直接按偏移写入，乱序到达的块不等待前面的块。不同对端可以并行领取不同的整片。发请求前必须取得名额和窗口，收到匹配的块头后才按可读字节竞争令牌。断线或暂停后，下一位 Peer 可[接力下载](docs/bt-parts.md#peer-断开后如何接力)，复用完整写入的块。校验时本地补零，整片通过协议校验且断点已提交后才发布。未选和禁止分享的真实内容会阻止其所在的整片发布。
5. [上传](src/bt/upload.rs) 在独立方向申请授权，单连接最多排队 64 个块请求。拨号与入站共用连接额度。下载过程中同一 TCP 连接双向传输需要两个方向的逻辑通道。无法取得上传通道时维持 choke 并继续下载。完成后有授权的上传仍可运行，其他对端也可重新连接。虚拟零占用线上下载或上传时计入共享带宽，不增加有效上传倍率。
6. 暂停、删除、手动停止分享和设置倍率使用 `task.id()` 及现有控制器命令。恢复时由调度方重新连接。会话正常关闭只代表本次连接结束，文件是否完成通过 `handle.snapshot(task.id())` 查询。持续分享需要上层保持入站服务或调度后续连接。

指定对端的 TCP 和 µTP 均可使用普通握手，或按 B4 策略协商 MSE/PE。磁力、自动找源和 µTP 的接入方式见 B5。控制预算的单条大小须能容纳握手和完整位图，位图消息长度为 5 加上片数除以 8 向上取整。

## B2 指定对端的纯 BT v2

使用 B1 的 `Torrent::parse → add → connect / accept` 流程，传入完整的纯 v2 种子和逐文件授权路径。入站和出站都使用已有的连接管理、分享策略和三协议共享限速器。私有种子仅使用 B5.2 的 Tracker 授权候选，手工指定对端会被拒绝。

### 身份和布局

- [元数据入口](src/bt/meta.rs) 按 [BEP 52](https://www.bittorrent.org/beps/bep_0052.html) 对原始 `info` 字节计算 SHA-256。`info_hash_v2()` 返回完整的 32 字节标识，v1 返回 `None`。任务指纹使用 `bt2:` 与完整摘要。握手用 `info_hash()` 取前 20 字节，来源登记仍用完整摘要。
- [文件树](src/bt/v2.rs) 按字典顺序展开，`files()` 仅返回树中真实文件，含零长条目。路径不额外拼接顶层 `name`。调用方每个文件提供一个 `Selected` 或 `Skip` 条目。相同根的文件共用经校验的元数据，各自独立选择、保存和授权。非空文件起点对齐到片边界，内核自动插入逻辑空隙，空隙不下载、不存盘、不参与进度或倍率。
- 片长必须为至少 16 KiB 的二次幂。种子必须有 `piece layers` 字典，每个大于一片的不同文件根都要有完整片层。拒绝缺失、多余、长度不符或不能归约到文件根的片层。除 bencode 上限外，当前实现限制每个种子最多 1,048,576 片，路径展开预算为 16 MiB，单文件最多 2³² 个叶块。

### 校验、分享和重启

1. [Merkle 校验](src/integrity/merkle.rs) 以 16 KiB 为叶块。末块仅哈希实际字节，文件边界外的缺失叶子使用 32 字节全零摘要。短单片文件按自身树高计算，多片文件的短尾片保留标准片层高度。磁盘窗口可以小于叶块。
2. [对端证明](src/bt/proof.rs) 通过 21、22、23 号消息请求哈希、返回哈希或拒绝请求。片层已经是叶层时直接使用种子。否则按组请求叶块及通向文件根的证明，逐字段关联响应，拒绝错配、未请求的响应和错误证明。证明消息独立检查。无论对端是否提供叶证明，正文都在整片写完后从磁盘回读并对照元数据校验。对端在请求后发出 choke 时，仍须收齐对应的 piece 或 16 号 reject 消息。
3. [上传证明](src/bt/proof_upload.rs) 可在 choke 状态下处理，受上传授权、控制预算和磁盘资源限制。仅允许查询已验证且准许分享的片。按需构造叶层，任务最多缓存最近一片的已校验摘要树。只把实际文件正文计入分享量。每次请求支持叶层或片层，起点按数量对齐，数量为 2 到 512 之间的二次幂。控制预算应同时容纳位图和最大哈希帧，可按 17,429 字节为哈希帧预留上限。请求字段的边界检查参考 [libtorrent 的校验实现](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/hash_picker.cpp#L54-L87)，数量上限采用 BEP 52 建议值。
4. [存储层](src/storage/managed.rs) 在新片首次提交前，从磁盘重算分片 Merkle 根。具备完整种子时从元数据恢复片根和高度。重新绑定种子时核对证据。

[元数据与选择测试](tests/bt/v2/metadata.rs)、[哈希消息测试](tests/bt/v2/proofs.rs) 和[互传与恢复测试](tests/bt/v2/exchange.rs) 使用独立构造的报文、两套临时任务库和真实回环 TCP。

## B3 指定对端的混合种子

1. `Torrent::parse` 分别解析 v1 列表与 v2 文件树。[布局检查](src/bt/hybrid.rs) 按路径组件比对真实文件的顺序、名称、长度和非空文件偏移。零长文件保留索引。v1 片尾填充必须精确补齐，最后一片可省略填充。缺失任一侧必要字段、两种路径编码存在歧义或片层不完整时拒绝建档。
2. `files()` 返回 v2 文件树中的真实条目。每项提供一个 `Selected` 或 `Skip`，无需为填充传路径。两套网络共用一个任务、一张[选片表](src/bt/pieces.rs)、一份分享计数和相同的动态限速器。填充不落盘，v1 线上发送的虚拟零消耗带宽，不计入分享倍率。
3. `info_hash_v1()` 和 `info_hash_v2()` 分别返回原始 `info` 的 SHA-1 和完整 SHA-256。任务指纹为 `bt-hybrid:` 加完整 SHA-256。`info_hash()` 返回默认的 v1 握手地址。按 [BEP 52](https://www.bittorrent.org/beps/bep_0052.html#upgrade-path)，[task.connect](src/bt/connect.rs) 用 v1 地址发起并声明可升级，收到匹配的 v2 地址时仅升级当前连接。已知 v2 来源用 `task.connect_via(Swarm::V2, address, config, deadline)`，拒绝回落到 v1。入站先核对地址和本地元数据。只有 v2 会话交换哈希证明。
4. [片校验](src/storage/managed.rs) 一次读取真实内容，v1 按声明补零计算 SHA-1，v2 按文件边界计算 Merkle 根。两者同时通过且断点提交成功才向两套网络发布。仅一种通过时终止当前会话并返回 `BtError::HashConflict(片号)`，不会按单版本完成该片。恢复时按任务指纹限制证据类型，重新绑定种子时核对原始片摘要、根、树高和填充长度。

[布局及大文件恢复](tests/bt/hybrid/metadata.rs)、[握手与联合取数](tests/bt/hybrid/sessions.rs) 和[损坏、选片与暂停](tests/bt/hybrid/integrity.rs) 的验证条件见[上游问题与回归测试](docs/upstream-regressions.md)。该批使用完整种子和指定对端。磁力、Tracker、DHT 和独立客户端互通分别见 B5、T2。

## B4 MSE/PE 连接协商

每次调用 `connect`、`connect_via` 或 `accept` 时传入 [bt::Config](src/bt/mod.rs)。通过 [encryption](src/bt/mse/mod.rs) 分别控制每条连接。MSE/PE 用于兼容现有 BT 对端的传输混淆，无法认证对端，也不提供现代传输安全保证。种子和分片校验规则不变。

| `bt::Policy` | 入站 | 出站 |
| --- | --- | --- |
| `Disabled` | 只接收普通握手 | 仅发普通握手 |
| `Allowed`（默认） | 接收普通握手和 MSE | 无提示先发普通握手，`prefer_mse = true` 时先发 MSE。只在早期等待对端应答超时或断开时换另一种方式重拨一次 |
| `Required` | 拒绝普通握手 | 必须完成 MSE，禁止回退 |

- [正文协商](src/bt/mse/handshake.rs) 由 `bt::Payload` 约束。`PreferPlaintext`（默认）与 `PreferRc4` 都接受两种模式，入站时按偏好选择，出站时由应答方选择。强制 MSE 仍允许协商后正文为明文。若正文必须持续 RC4，同时设置 `Required` 和 `Rc4Only`。
- 出站握手受调用方截止时间、网络单次尝试上限和 `idle_timeout` 约束。允许重试时第一次握手最多占用剩余单次尝试时间的一半。收到有效 MSE 确认后不再回落。身份错误、无效字段、暂停、撤销或本地预算超时不触发重拨。每次重拨由[原通道](src/network/direct.rs)重新申请额度，使用新套接字和独立流状态。
- [密钥计算](src/bt/mse/crypto.rs) 在阻塞线程池运行，每引擎最多并行四个作业，受可用并行度限制。握手使用共享控制预算，启用 MSE 时单条预算至少 636 字节，另须满足位图和哈希消息大小限制。正文继续按实际已读写字节竞争共享令牌。[流处理](src/network/direct/cipher.rs) 不预读正文，每条 RC4 写连接最多保留 4 KiB 备用密钥流。
- `handle.bt_handshakes()` 分开返回入站与出站的普通、MSE 后明文、持续 RC4 及未完成次数。每次已进入握手的 TCP 连接只记录一次。一次握手失败后重拨成功会得到一次未完成和一次成功。占比的分母只含完成握手的连接。统计限本次引擎运行。`task.received_only_via_mse()` 只观察当前任务句柄存活期间新验证的片，恢复断点不算新下载。
- [回环互通测试](tests/interop/reference.rs) 在 macOS arm64 编译[独立参考进程](tests/interop/libtorrent.cpp)，从仓库外的 `../tools/libtorrent/arm64-osx/{include,lib}` 读取 libtorrent 2.1.3 参考端依赖。仅监听本机，禁用外部发现。v1 的三种握手分别由 Rust 主动下载和接收入站上传，核对两端文件及协商计数。纯 v2、混合升级和混合直连 v2 由两个 Rust 内核互传。上游问题与边界见[回归记录](docs/upstream-regressions.md)。

需要参考客户端时，在本目录执行 `cargo test --locked --test bt mse::reference -- --ignored`。常规测试默认跳过依赖外部工具链的用例。可用 `cargo test --locked -- --include-ignored` 将其计入全量验收。

## B5 磁力和自动发现

### B5.1 指定对端的磁力任务（本机已验收）

1. [Magnet::parse](src/bt/magnet/uri.rs) 接受十六进制或 Base32 的 `btih`、完整 SHA-256 的 `btmh:1220…` 或两者。磁链最大 64 KiB。磁链和种子都按原顺序保留前 512 个有效且不重复的 Tracker，超出部分不影响后续参数。磁链的数字对端地址上限仍为 64 个，选文件区间最多 1024 段。展示名称、Tracker、`x.pe` 和 `so` 只作提示，不触发自动访问和文件授权。
2. [magnet.add(&handle, directory, paused)](src/bt/magnet/mod.rs) 通过持久化控制器建档。规范化 URI 的 SHA-256 与绝对目录共同区分任务。API 5 在任务库保存磁链及本任务的 Tracker 参数。重复添加保留暂停等意图，删除后重加换实例。待解析时 `selected_size` 为 `None`，没有输出文件。
3. [pending.fetch(address, swarm, config, deadline)](src/bt/magnet/fetch.rs) 仅向调用方明确批准的地址请求，连接沿用 B4 策略。初始版本须在链接中声明。按 [BEP 10](https://www.bittorrent.org/beps/bep_0010.html) 协商扩展，按 [BEP 9](https://www.bittorrent.org/beps/bep_0009.html) 顺序接收每块至多 16 KiB 的原始 `info`。校验全部声明的摘要，再检查混合布局并按文件根请求 [BEP 52 片层](src/bt/magnet/layers.rs)。混合资源若在 v1 连接上仍缺片层，只对同一地址另发起一次 v2 连接。拒绝、超时和校验失败都保留待解析任务。
4. 用 `pending.magnet().selection(metadata.torrent())` 获取与 `Torrent::files()` 同序的选择建议。[BEP 53 草案](https://www.bittorrent.org/beps/bep_0053.html) 的编号从零开始，区间含两端。零长文件保留编号，混合和纯 v2 使用真实文件顺序，纯 v1 的显式填充保留位置且不选中。调用方按 K7 提供本地路径与分享授权。
5. [pending.bind(metadata.into_torrent(), entries)](src/bt/magnet/mod.rs) 等待同一任务的解析通道退出，核对身份、实例和布局后创建文件，返回原编号的 BT 任务。后续使用 `connect` 或 `accept` 下载和分享。直接使用底层接口时，调用方需管理 `metadata.metainfo()`、原始链接与授权。API 5 由 Rust 保存校验过的交换元数据，按实例恢复磁链、文件选择及输出授权。最小种子仅含原始 `info` 和必要的片层。

自动解析时，每个任务在连接和拨号预算内最多同时尝试 19 个候选，同优先级在已经到期的 IPv4、IPv6 地址间轮换。TCP 建连最多等待 5 秒，握手、µTP 和 Tracker 沿用各自原有时限。握手成功后才获取元数据许可，每引擎同时最多两次元数据获取，超限返回 `Busy`。首份通过校验的元数据会结束本轮，释放其余连接。每条连接只留一个在途请求，不拼接不同来源的前缀。重建后的种子上限为 16 MiB，按根去重后获取全部必需片层，包含尚未选中的文件。解析数据和证明走共享控制预算，不计入正文流量或分享倍率。控制消息上限须能容纳实际帧，最大扩展帧为 32774 字节，未解析布局前最大位图帧为 131077 字节。只有持有上传通道并允许上传的会话才响应元数据请求，每连接最多发送两份种子所需的块数。

**隐私边界**　仅凭磁力摘要无法提前获知 `private`。本批不自动使用任何发现来源。手工指定的对端在获取 `info` 时已知寻址标识，若解析发现私有标志，立即停止，不再请求片层或传输正文。已知私有资源不得交给手工对端。严格私有模式先提供可信种子，按 B5.2 筛选所属 Tracker。

[磁力回归](tests/bt/magnet.rs) 与[逐帧测试](tests/bt/magnet/wire.rs)覆盖暂停重启、删除重加、绑定时撤销连接和片层证明。[独立 libtorrent 进程](tests/interop/reference.rs)在 macOS arm64 通过持续 RC4 分别验证 v1 和纯 v2 获取元数据、绑定、重连并下载。完整上游依据和未覆盖场景见[回归记录](docs/upstream-regressions.md)。

### B5.2 HTTP、HTTPS 和 UDP Tracker（本机已验收）

1. 从 [bt::tracker::Settings](src/bt/tracker/mod.rs) 设置本机 Peer ID、实际监听端口、Tracker 和 Peer 地址策略。调用 `Client::new` 使用 WebPKI 信任集，`with_trusted_roots` 接受替代的 DER 根证书。访问策略先核准原 URL，解析后再核准固定地址。Peer 策略在接收列表和新建连接前各执行一次。应用负责限制允许访问的网络范围。
2. 已有种子用 `client.session(&task, swarm)`。外层 `announce-list` 优先于 `announce`，按 [BEP 12](https://www.bittorrent.org/beps/bep_0012.html) 分组，同层打乱顺序，优先使用当前成功站点。公开混合任务允许两种寻址版本分别建会话，同一版本只允许一个。两个版本共用网络层的单任务 20 个 Tracker 首轮名额。
3. 只有明确允许公开发现的磁力任务才用 `client.public_magnet(&pending, swarm)`。从报告中的候选调用 `peer.fetch(config, deadline)`，按 B5.1 选择并授权文件。用 `session.bind(metadata, entries)` 获得原任务和仍有效的候选，保留通告密钥及重询时间。通过 `peer.connect(config, deadline)` 下载和分享，握手使用通告时的本机 Peer ID。
4. 调用方循环等待 [session.next(deadline)](src/bt/tracker/session.rs)，每次返回一个成功通告或本轮错误。首次发开始事件，后续按重询时间等待。任务完成、策略停传、恢复和换网会触发状态复核。公开任务的种子内置站点、磁链站点和追加站点统一按各自的到期时间排队，任一请求结束就提交结果并继续调度。开始写入正文后仍持续查询到期站点。每站仍遵守自己的重询间隔，已有授权不会延期。某个站点成功返回空列表也不会阻塞其他站点。仅私有任务保留单站授权和故障切换。获取报告后由上层决定连接哪些候选。销毁会话会撤销授权及关联连接。正常退出或删除前如需通知站点，应先等待 `session.stop(deadline)`，再释放会话。直接暂停、强制删除和关闭引擎只撤销网络操作，避免暂停期间额外发包。
5. `left` 包含未选文件中尚未验证的真实字节，排除虚拟填充。磁力解析前使用 1 避免宣称做种。启动即完整和仅完成部分选择均不发整种完成事件。Tracker 上下行统计读取本次运行的任务正文计数，独立于持久化的分享倍率。[BT 任务恢复数据](src/bt/resume.rs)按站点保存完整 URL、来源和种子分层。同一站点下的 V1、V2 通告各自记录间隔、下次时间、失败退避和流量。恢复时从任务输入重新核对原始站点，公开任务再合并手动追加项。Tracker ID、临时连接和来源授权不持久化。

[私有资源](https://www.bittorrent.org/beps/bep_0027.html) 必须先有完整可信种子，并由策略确认种子内的 Tracker。单个任务在两个寻址版本之间也只允许一个通告会话。仅当前站点失败才切换，切换时撤销旧候选和连接。普通登记接口自行标记私有也无法获准。当前只开放私有出站及其双向传输，手工入站、公共补源和外部会合均关闭。只有磁力链接且不能确认隐私时不进行公开发现。

| 边界 | 处理 |
| --- | --- |
| [发现许可](src/network/discovery.rs) | Tracker 首轮最多 20 个在途请求，全部站点已有结果后最多 1 个。Peer 最多 19 个，合计服从[任务连接上限](docs/connection-budget.md)。收尾通告仍受网络硬上限约束。等待重询不占套接字和正文名额。可用 `network.usage().discoveries` 查询在途数量。强制代理且无对应驱动时，在 DNS 前拒绝。 |
| [HTTP(S)](src/http/wire.rs) | HTTP/1.1 控制请求复用头、长度和分块检查。禁止自动跳转和内容解压。拒绝覆盖内核通告参数，限制外层 URL 为 4096 字节、去重后 64 个，响应体最多 256 KiB。普通列表只收数字地址，紧凑列表支持 IPv4 和 IPv6。 |
| [UDP](src/bt/tracker/udp.rs) | 校验源地址、事务号、动作和地址宽度。按 15 秒起步指数重传，受单次尝试和调用方截止时间限制。连接 ID 满一分钟刷新。按 BEP 41 分段发送路径和查询，通告超过 1200 字节拒绝。 |
| 重询及错误 | 取 interval 和 min interval 较大值，限制在 60 秒到 7 天内。每个站点按寻址版本独立计算连续失败次数，每次增加 30 秒，最长 30 分钟。有效回复清零，空列表也算成功。恢复任务只缩短超出新策略的失败等待，保留服务端给出的成功通告间隔。本地容量不足先等额度，暂停超过预定时间后只补发一轮，保留单任务暂停。候选最多 1024 个并受网络来源上限约束。 |

[Tracker 回环](tests/bt/tracker.rs)、[HTTP(S) 和 UDP 报文](tests/bt/tracker/wire.rs)以及[纯 v2 磁力互通](tests/bt/v2/exchange.rs)覆盖授权、限频、撤销、切换和加密下载。上游依据见[回归记录](docs/upstream-regressions.md)。公网 Tracker、独立客户端联合发现及跨平台长时间运行留给 T2。

### B5.3 IPv4 DHT（本机已验收）

按 [BEP 5](https://www.bittorrent.org/beps/bep_0005.html) 实现 Mainline DHT 的引导、查找、发布和入站应答。节点只保存来自网络的短期登记，入站查询不会读取任务库。

1. 调用 [Node::bind(&handle, listen, settings)](src/bt/dht/mod.rs)。每个引擎共用一个 IPv4 UDP 端口。`listen` 可用零端口，`settings.port` 填实际提供 BT 连接的端口。另传本机 Peer ID、至多 64 个数字引导地址、DHT 节点和 BT 对端各自的地址策略。应用负责限定允许访问的网络范围。引导表为空时仍可应答，主动查找需要可用的引导地址。内核不内置公网引导站。
2. 公开任务用 `node.session(&task, swarm)`。仅在明确允许公开查找时用 `node.public_magnet(&pending, swarm)`。混合任务可分别建立 v1 和 v2 会话。v2 只在查询和发布时使用 20 字节寻址值，元数据仍按完整 SHA-256 验证。已知私有任务禁止创建 DHT 会话，无法确认隐私时不要公开查询。
3. 循环调用 [session.next(deadline)](src/bt/dht/session.rs)，一次返回候选、有效查找应答数、发布确认数及下一轮时间。与 Tracker 共用 [Peer](src/bt/discovery.rs) 的授权检查和 `fetch → bind → connect` 流程。网络换代或会话关闭撤销授权。绑定前仅查找。首个可分享分片校验并持久化后唤醒等待中的会话，重新取得令牌并按当前分享策略发布。停止分享撤销排队的发布。DHT 没有主动撤回接口，远端已缓存的地址按对方策略过期。
4. 有发布确认时 15 分钟后重询，只有候选时 5 分钟，空结果 1 分钟。查找连续失败每次增加 15 秒，最长 5 分钟，成功后清零。等待下轮期间不占任务发现额度。每次查找最多维护一个过期桶。用 `node.contacts()` 导出至多 64 个新鲜地址作为未来引导提示，恢复时重新验证。换网、离线、关闭 P2P 或切换代理会撤销节点，恢复后重新绑定。调用 `node.shutdown().await` 等待共享端口及在途事务释放。

| 边界 | 处理 |
| --- | --- |
| [网络与限速](src/network/discovery.rs) | 每引擎一个物理名额，`network.usage().dht_bound` 显示占用。DHT 和 ED2K 队列重询共用 4 个逻辑轮次，每任务同一时刻一轮，Tracker 另按网络层站点名额准入。查询动态竞争每 IP、并发拨号和每秒拨号额度，收发消耗共享的控制报文预算，不占正文配额。全局或 BT 暂停时停止应答。单任务暂停只撤销该任务的查找和发布。 |
| [查找](src/bt/dht/search.rs)与[路由](src/bt/dht/routing.rs) | 每个目标最多 3 路并发、32 次请求，候选队列保留最近的 128 项。桶容量 8，仅分裂包含自身的满桶。转介地址经直接应答验证后才可入表。15 分钟无有效活动的地址不再对外返回。连续两次可归因于远端的最终超时才淘汰。 |
| [报文](src/bt/dht/wire.rs)与[事务](src/bt/dht/rpc.rs) | 限制 1024 字节，校验来源、事务号和已知节点 ID。只处理 ping、find_node、get_peers、announce_peer。BT 来源还要经过独立的 Peer 策略，拨号前再次检查。 |
| [入站限制](src/bt/dht/store.rs) | 每个 IPv4 /24 每秒至多处理 16 次查询。令牌绑定当前节点、来源 IP、目标和 5 分钟时间窗，接受当前和上一窗。登记保留 30 分钟，最多 256 个目标，每目标 64 个地址、每个 /24 至多 8 个。每次返回至多 32 个。 |

[三节点回环](tests/bt/dht.rs)、[独立 UDP 报文](tests/bt/dht/wire.rs)、[纯 v2 磁力](tests/bt/v2/exchange.rs)和[容量及时钟测试](src/bt/dht/tests.rs)覆盖找源、发布、加密下载和撤销。在 macOS arm64 上用[独立 libtorrent 2.1.3 进程](tests/interop/reference.rs)作为 DHT 节点，分别验证 v1 和纯 v2 的发布与查找。两个 Rust 实例间通过 MSE 获取元数据及正文。上游依据见[回归记录](docs/upstream-regressions.md)。本批未验证公网引导、跨平台互通和长时间路由维护，IPv6 DHT 留待跨平台验收。

### B5.4 标准 PEX（本机已验收）

按 [BEP 10](https://www.bittorrent.org/beps/bep_0010.html) 和 [BEP 11](https://www.bittorrent.org/beps/bep_0011.html) 在已有 BT 连接上交换对端。只支持 `ut_pex`。起始连接由 Tracker、DHT 或应用批准的地址提供。

1. 在建立初始连接前，对已绑定公开元数据的任务调用 [bt::pex::Session::new(&task, settings).await](src/bt/pex/mod.rs)。每任务只允许一个活动会话。已知私有任务拒绝开启，磁力元数据阶段不声明 PEX。未创建会话的任务保持原有握手行为。
2. 在 `Settings` 中传入与实际连接一致的本机 Peer ID 和可选的 BT 监听端口。`peer` 判断是否接收并连接引荐地址，`forward` 分别检查接收方和拟公开的地址。两者可以独立设置。仅对本次开启后建立且本机标识匹配的连接生效。
3. 用 `session.peers()` 读取快照，或循环等待 `session.next(deadline)`，一次返回两个寻址版本下当前未连接的候选。空列表也表示有效更新。按 [peer.swarm()](src/bt/discovery.rs) 区分版本，由应用选择候选并调用 `peer.connect(config, deadline)`。内核不会自动拨号。单次取出的候选五分钟内有效，使用前重新检查授权和地址策略。
4. 每条引荐随所属连接退出、对端停用扩展或发来 `dropped` 而移除。最后一条引荐消失时撤销尚未完成的拨号。已经独立握手的连接可继续传输。释放本地 PEX 会话会撤销该会话发起的连接，保留其他来源建立的独立连接。换网后重新创建会话，暂停期间停止交换，恢复后从可用连接获取候选。

| 边界 | 处理 |
| --- | --- |
| [扩展握手](src/bt/extension.rs) | 按连接、方向分别使用协商编号。增量握手保留未提及的映射，编号零关闭对应扩展。重新开启后按原限频发送新快照。入站连接只公开对方在握手中明确声明的监听端口。 |
| [候选与转发](src/bt/pex/book.rs) | 只通告已握手且当前在线的邻居，过滤接收方自身、同一 Peer ID 和其它寻址版本。收到的列表不能直接转发。引荐方声明的做种、加密、µTP 和打洞标志均不能决定本地选片、传输或会合权限。 |
| [容量](src/bt/pex/wire.rs) | 单帧 PEX 字典上限 8 KiB。接收首次列表每类至多 256 项，之后新增、移除各至多 50 项，IPv4 与 IPv6 合并计算。候选总量最多 512 且受网络来源上限约束，每个引荐方最多占一半向上取整且至多 50 项。非回环地址按同一寻址版本和 IP 去重。 |
| [通告与限速](src/bt/pex/channel.rs) | 每连接每分钟至多发送一次，按实际送达快照生成增量。接收侧允许 5 秒时钟和网络抖动，连续三次过早通告会关闭该连接。共用控制消息预算和连接写锁，排队期间拓扑、扩展编号或策略变化时复核，未写出的地址不计入已通告列表。 |

[独立报文](tests/bt/pex.rs)、[转发和撤销](tests/bt/pex/forward.rs)以及[三节点加密下载](tests/bt/pex/exchange.rs)覆盖 v1、纯 v2 和混合任务的版本隔离。macOS arm64 上的[独立参考进程](tests/interop/reference.rs)用 v1 双向验证 PEX。libtorrent 2.1.3 根据 Rust 通告找到做种端并经 MSE 下载，另一路由 Rust 接收 libtorrent 的通告并在引荐连接关闭后撤销候选。公网、大规模种群、IPv6 实网和跨平台互通留待 T2。上游依据见[回归记录](docs/upstream-regressions.md)。

#### B5.4.1 从引荐到协同建连

[三节点测试](tests/bt/runtime/three_peers.rs)中，A 的 Tracker 只返回 B。B 通过 PEX 引荐 C。A 和 C 独立完成握手后，先让 B 离线，再给 C 提供样本，检查 A 的落盘内容、双方的正文计数及关闭后的资源占用。

- **A 发起**。托管公开任务在绑定元数据、启用 PEX 与 µTP 后协商 [BEP 55](https://www.bittorrent.org/beps/bep_0055.html)。先尝试配置允许的直连方式。仅在建连被拒、超时或不可达时，[向仍在线且实际引荐过该端点的 B 请求协调](src/bt/pex/punch.rs)。本机资源不足和握手身份不符不会触发会合。每任务最多同时等待 4 条答复，每条等待至多 5 秒，不占用拨号许可。
- **B 协调**。[引荐方](src/bt/pex/punch/relay.rs)核对正在连接的双方、寻址版本、扩展协商和双向 `Settings.forward` 授权，分别发送 CONNECT。仅交换端点。µTP 使用观察到的地址，TCP 入站须有扩展握手声明的端口。每条连接每秒最多处理一次会合请求。原生 App 关闭地址转发。
- **C 接受**。仅显式设置 `BtUtp::accept_holepunches()` 时接受被动邀请。每任务最多保留 4 条，8 秒过期，每条邀请只能消费一次，同一引荐方的连接间隔至少 10 秒。发起方接受本人请求的匹配答复无需打开通用入站。两端复用各自的 [µTP 端口](src/network/utp/punch.rs)，仍受网络准入、地址策略和 BT 身份校验约束。暂停、离线或引荐连接退出会撤销等待中的会合。已独立完成的握手不依赖 B 留在线上。
- **观察结果**。设置 `DOWNLOAD_KERNEL_BT_LOG=1`。按本机任务与 `round` 区分 `punch.request` 排队、`punch.sent` 写出和 `punch.connect` 收到协调。只有 `punch.connected` 表示 BT 握手成功。使用同一个 `conn` 关联 `peer.verified` 确认取得有效分片。直接路径查 `peer.direct` 的 `sources`，多个来源需单独标注。不同进程的连接和轮次编号不能互相对应。
- **验收范围**。运行 `cargo test --locked --test bt runtime::holepunch`。覆盖[请求、暂停和端口回退](tests/bt/runtime/holepunch.rs)、[B 的转发策略及错误码](tests/bt/runtime/holepunch_relay.rs)和三内核回环。控制回包与本机同时拨号不能代替公网双 NAT 验收。

### B5.5 µTP 双向传输（本机已验收）

1. 用 [UtpEndpoint::bind(&handle, local, allow)](src/bt/utp.rs) 绑定本机 UDP 地址。每引擎一个 µTP 端口，克隆句柄共享端口。与 DHT 分开绑定。端口零由系统分配，用 `local_addr()` 查询。如果要从 DHT、Tracker 或 PEX 发布地址，须配置实际可达的 BT 端口。
2. 已授权的公开种子用 [task.connect_utp(&endpoint, address, swarm, config, deadline)](src/bt/connect.rs) 拨号，或用 `task.accept_utp(&endpoint, config, deadline)` 接入一条新连接。一次接入只按指定任务检查握手，尚未实现按种子自动分派入站连接。多个不同种子的接入调用竞争同一队列时，收到不匹配的握手会拒绝连接。
3. 磁力任务可用 [pending.fetch_utp(&endpoint, address, swarm, config, deadline)](src/bt/magnet/fetch.rs) 请求元数据。使用发现候选时调用 [peer.fetch_utp(&endpoint, config, deadline) 或 peer.connect_utp(&endpoint, config, deadline)](src/bt/discovery.rs)。两者都会复查候选的任务、授权、时限和网络版本。私有资源只允许受信 Tracker 的出站候选。调用方显式选择 TCP 或 µTP，握手重拨保持原传输方式。
4. 使用 `network.usage().utp_bound` 检查端口，`network.connections(task.id())` 查看 `Path::Utp`、方向和通道，`endpoint.retransmissions()` 查看数据和 FIN 的重传次数。`endpoint.shutdown().await` 撤销全部克隆上的操作并等到端口释放。切换网络后重新绑定，强制代理或禁用 P2P 时拒绝直连。

| 边界 | 处理 |
| --- | --- |
| [传输准入](src/network/utp/mod.rs) | 依来源地址和接收编号分派。未应答 SYN 队列最多 32 项，每连接收包队列最多 64 项，单包上限 2048 字节。应答 SYN 前取得入站和任务许可。全局或 BT 暂停会使之前的待处理包失效。 |
| [流量与重传](src/network/utp/flow.rs) | 接收窗口 64 KiB，每连接最多 64 个在途包，单包发送载荷最多 1150 字节。累计和选择确认配合快速重传及超时退避。[拥塞窗口](src/network/utp/congestion.rs) 依据单向排队时延独立调整，目标 100 毫秒。 |
| [共享限速](src/network/direct/stream.rs) | HTTP、BT、ED2K 竞争同一正文预算。BT 正文提交到有界发送流或从有序流读取时扣费。每次 µTP 收发的协议头使用控制消息预算。原始分段重传不会重复扣正文或增加分享量。正文账本不代表 UDP 网卡总流量，也不保证对端落盘。 |
| [关闭](src/network/utp/driver.rs) | 正常完成和达到分享目标时，先确认已获许可的字节，再结束连接。最终确认丢失时，端口保留至多 128 条收尾记录，最长 15 秒，只应答匹配的重复 FIN。暂停、删除和换网可以中断等待。 |

[逐包测试](src/network/utp/tests.rs)覆盖序号及时间戳回绕、选择确认、乱序尾包和退避。[回环测试](tests/bt/utp.rs)覆盖三倍停传、零窗口暂停、全局额度热改和三节点纯 v2 做种。在 macOS arm64 上关闭参考端 TCP，使用[独立 libtorrent 2.1.3 进程](tests/interop/reference.rs)验证 v1 双向 µTP 与 MSE/RC4。详细问题及未覆盖范围见[回归记录](docs/upstream-regressions.md)。

### B5.6 多来源联合管理（本机已验收）

[联合发现会话](src/bt/discovery/session.rs)复用 Tracker、DHT、PEX 和现有 [Peer](src/bt/discovery.rs) 的 TCP、µTP 接口。应用可继续单独驱动每种机制。需要同地址去重和多来源撤销时，每个任务使用一个联合会话。

1. 完整种子使用 `bt::discovery::Session::new(&task, peer_id)`。已确认允许公开发现的磁力任务使用 `Session::public_magnet(&pending, peer_id)`。初始没有启用的来源，所有机制使用相同的本机 Peer ID。
2. 按需调用 `enable_tracker(&client, swarm)`、`enable_dht(&node, swarm)` 和 `enable_pex(settings).await`。混合任务的 Tracker 和 DHT 可以分别启用 v1 和 v2。PEX 在公开元数据绑定后开启，仅作用于随后建立的连接。私有种子仅接受单个受信 Tracker 会话。
3. 用 `enabled()` 查看注册项，显式调用 `next(source, deadline).await` 等待该来源的一轮结果。Tracker 和 DHT 的报告带下次重询时间，PEX 报告邻居变化。一次只驱动一个来源，等待时可取消该次调用并切换来源。调用方负责调度和退避，不会产生隐式轮询。
4. 调用 `peers().await` 获取当前可选择的地址。用 `peer.sources()` 查看此快照中尚有效的授权。调用 `peer.fetch` 或 `peer.fetch_utp` 获取元数据后，用 `session.bind(metadata, entries).await` 一次绑定所有活动来源。保留原任务编号、通告身份、重询时间及有效候选。重新读取候选并显式调用 `peer.connect` 或 `peer.connect_utp`。
5. `disable(source)` 立即撤销本地授权。需要通知 Tracker 时使用 `stop_tracker(swarm, deadline).await`。释放联合会话会撤销该会话的全部授权。停用任务内的 DHT 查找不影响其它任务共用的节点。

| 边界 | 行为 |
| --- | --- |
| 地址和身份 | 在同一任务实例、网络版本、任务阶段和寻址版本内按数字 IP 和端口去重。相同地址在 v1 和 v2 仍是两个候选。来源合并不证明节点身份，握手仍检查预期 Peer ID 和种子。 |
| 容量与并发 | 轮流读取各来源的最近一轮候选，联合结果最多为当前 `limits.sources` 项。列表满后继续合并已入选地址的授权。不同快照并发连接同一候选时只有首次能占位，重复请求在网络拨号前返回 `Busy`。 |
| 撤销 | 各来源单独检查有效期和地址策略。一次连接仅使用拨号时通过检查的授权，后续新增来源须重新取快照。最后一条授权撤销后关闭相关连接。PEX 引荐方退出只撤销未完成的握手，已经独立验证的连接仍受本地 PEX 开关约束。 |
| 暂停与网络变化 | 暂停后不返回候选，恢复时重新检查时限和策略。换网或关闭 P2P 后旧授权永久失效。再次启用时由调用方驱动 Tracker 重新通告，丢弃旧站点标识。DHT、PEX 和 µTP 按需重新建立。单独关闭 P2P 保留 HTTP 的网络版本。 |

[候选和权限回归](tests/bt/discovery.rs)覆盖双来源撤销、重复拨号、暂停恢复、容量和策略热改。[磁力联合回归](tests/bt/discovery/metadata.rs)用纯 `btmh` 同时取得 Tracker 和 DHT 候选，校验后合并 PEX 对同一地址的引荐，再分别只保留 Tracker 或 DHT，通过 µTP 与 MSE 完成下载。混合磁力单独验证两套寻址版本的开关。上游代码、变更记录和实际复现见[回归记录](docs/upstream-regressions.md)。

B5 勾选范围为本机协议验收。应用层调度、持久化发现开关、真实网络变化、长期做种及跨平台验证分别留给 A1 和 T2。BEP 55 已通过本机三节点及[独立 libtorrent 作为 B 的协调测试](tests/bt/runtime/libtorrent_broker.rs)。[公开样本测试](native/README.md#公开-bt-样本验收)区分会合应答、µTP 建连和分片交付。真实双 NAT 及自有会合服务仍待独立验收。

## E1 指定对端的 ED2K

1. [Link::parse](src/ed2k/link.rs) 解析文件链接，校验转义、文件大小、MD4、可选的 `p=` 哈希集和 `h=` 提示。输入上限 2 MiB，单文件上限 256 GiB。文件名只供展示，`sources` 中的 IP 和端口只供上层筛选。每个任务本轮至多保留 256 个来源提示，内核不会自动拨号。AICH 局部修复留给 M3。
2. 与 HTTP、BT 共用持久化的 `EngineHandle`。用 [link.add(&handle, output, paused)](src/ed2k/task.rs) 指定已批准的绝对输出路径。规范化链接的摘要和请求路径共同决定任务，文件大小与哈希用于校验内容。原生管理层重启后按实例恢复输入和授权，保留暂停状态与分享策略。已保存的哈希集可独立恢复。空文件或只缺完成回执时调用 `task.finish_if_ready()`。
3. 通过 [ed2k::Config](src/ed2k/mod.rs) 指定本机用户哈希、TCP 端口、可选的预期对端哈希、磁盘编号、空闲超时、Peer TCP 混淆策略和压缩开关。对已批准的地址调用 [task.connect(address, config, deadline)](src/ed2k/connect.rs)，未完成的任务发起下载，已完成的任务提供分享。用 `task.accept(stream, config, deadline)` 接管已筛选的入站连接，提供当前任务的上传。BT 和 ED2K 共用[直连准入](src/network/direct.rs)。[握手](src/ed2k/hello.rs) 核对用户哈希并协商能力，用户哈希不能证明身份。截止时间使用 Tokio 单调时钟，覆盖整场会话。断线重试由上层安排。
4. [文件协商](src/ed2k/session/control.rs) 按文件名、分片状态、缺失的哈希集和上传队列推进。通过 `task.peers()` 查询连接阶段和远端排队名次。远端排队期间不占下载名额或数据窗口。每个对端获准下载后最多有三个在途块，允许乱序返回，每个实际数据片同时只有一个下载方负责。单块最多 180 KiB。[上传队列](src/ed2k/upload.rs) 报告初始名次，受共享调度器控制。每条请求可含三个互不重叠的区间，每个对端最多缓存九个待处理区间。停止分享后隐藏分片状态。只有已验证且仍获授权的片可读。
5. 每片 9,728,000 字节。非空文件恰好整除时，空片 MD4 参与哈希集校验，下载只请求实际数据。哈希集必须与文件根相符。换来源时，[会话](src/ed2k/session.rs) 通过任务中的 Piece 交接未写完的区间，保留已成功写盘的非连续数据，未收完的块重新请求。[存储层](src/storage/managed.rs) 写后复核分片 MD4。若校验失败且继承过数据，当前来源只补下继承的区间一次。仍失败就重新领取整片。只有整片校验成功才发布重启可用的断点。上传已恢复的片时只读取请求区间。边界处理对照 [aMule 3.2.0 文件哈希实现](https://github.com/amule-org/amule/blob/3.2.0/src/KnownFile.cpp#L339-L367)。
6. [块传输](src/ed2k/block.rs) 支持 32 位和 64 位偏移、分帧正文及 zlib 压缩。通过共享限速器按实际传输的正文计量上传、下载及分享倍率，解压范围受请求窗口约束。压缩输出需要额外窗口，空间不足或压缩无收益时发送原文。本地排队和令牌等待受总截止时间约束。帧头走控制消息预算，普通控制帧载荷上限 64 KiB，哈希集帧载荷上限 1 MiB。控制预算的单条上限要容纳整个哈希集和帧头，共 `24 + 16 × 哈希数` 字节。

线格式核对了 aMule 3.2.0 的 [TCP 操作码](https://github.com/amule-org/amule/blob/3.2.0/src/include/protocol/ed2k/Client2Client/TCP.h#L26-L97)、[握手能力](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L1268-L1330)及[请求与压缩块处理](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadClient.cpp#L746-L915)。E1 限于指定对端的直接 TCP 传输。Server、Kad2、来源交换、回调、队列重询、混淆和安全识别归入 E2。

## E2.1 ED2K Server 连接

1. 使用 [server::Client::start(&handle, settings)](src/ed2k/server/mod.rs) 显式启动。每个引擎只有一个 Server 驱动。使用运行时托管查源时无需手动启动。提供与 Peer 握手一致的用户哈希、对外 TCP 端口、1 到 64 个 IPv4 地址和同步地址检查函数 `allow`。按给定顺序去重并在每次拨号前复核。只支持直连 TCP，强制代理时拒绝启动。启用前应明确批准目标，明文登录会发送本机用户标识及端口。 如需混淆传输或自定义登录能力，请用 [E2.7.2 的启动接口](#e272-ed2k-server-混淆与扩展查源)。
2. [网络管理器](src/network/server.rs) 按实际目标地址检查全局连接、单 IP、并发拨号、每秒拨号和回调预留。一次登录只占一个物理名额，`usage().ed2k_server` 表示已计入 `dialing` 或 `connected`。退避或暂停时归还名额。Server 不占文件的下载、上传、磁盘及正文窗口。
3. 用 `client.snapshot()` 读取快照或用 `let mut updates = client.subscribe()` 建立订阅，循环调用 `updates.next().await` 接收最新状态。只有 `Online` 提供本次登录的连接编号、High ID 或 Low ID、服务器声明的能力和最近报告的用户数、文件数。重连不继承 ID 和统计。服务器下发的端口、列表、回调或欢迎语不能更改下一次拨号目标。
4. [登录和保活](src/ed2k/server/wire.rs) 使用共享控制预算。当前登录包 69 字节，最短 ID 回复 10 字节。任一方向未配置或无法容纳最小报文时在本地等待。接收完整控制帧时单条预算须覆盖 6 字节头和实际线载荷，压缩前后载荷各限 64 KiB。可将 `keep_alive` 设为至少一分钟的空闲间隔，或用 `None` 关闭。保活仅发送文件数为零的报文，不公布文件信息。
5. [驱动](src/ed2k/server/driver.rs) 将 TCP 建连和登录限制在 `timeout`、`attempt_timeout` 的较小值内。收到首字节后整帧也受此时限约束。失败后立即尝试其他已批准且可用的地址。每个地址独立计时，登录失败或短连接断开后每次增加 15 秒，最长 5 分钟。在线满一分钟后才清除短连接的连续失败记录。
6. 单任务暂停或移除不会关闭共享连接。最后一个任务移除后，运行时仍保留登录，后续任务可直接复用。全局或 ED2K 暂停会撤销拨号、登录和在线连接，等待释放后再确认。所有相关暂停解除后自动重新登录。离线、换网、代理变化或关闭 P2P 会结束整个驱动，运行时会在任务恢复后按配置重新登记，手动启动的客户端需由调用方重建。显式调用 `client.shutdown().await` 可只停 Server 并等待释放。释放最后一个客户端句柄也会请求停止。

[报文](tests/ed2k/server.rs)、[计时](tests/ed2k/server/timing.rs)和[管理](tests/ed2k/server/management.rs)使用本机回环 TCP 与独立组帧验收。[上游复核](docs/upstream-regressions.md#e21-ed2k-server-连接)记录已验证的故障顺序。此阶段不自动查询来源、发布共享文件、监听验证回连或处理 Low ID 回调。没有连接公网服务器，独立客户端互通留给 T2。

## E2.2 ED2K Server 查源与发布

在 E2.1 的客户端上调用 [`client.track(&task, peer_policy).await`](src/ed2k/server/tracking.rs) 登记任务，保留返回的 `Tracking`。登记意味着允许向已选 Server 发送文件哈希和大小，获准分享时还发送链接内的文件名。显式登记的生命周期独立于本地任务。丢弃登记会撤销本任务后续的查询、发布和新拨号，已经建立的文件传输仍受任务、连接和分享策略控制。换网后须重新启动客户端并登记任务。

| 场景 | 行为 |
| --- | --- |
| 新增、继续或重新登录 | [调度](src/ed2k/server/exchange.rs)在有额度时按双方能力发送 `OP_GETSOURCES` 或 `OP_GETSOURCES_OBFU`，同一客户端每个服务器 IP 的突发上限为 5 个文件，此后每 20 秒恢复一个名额，常规重询间隔 800 秒。重连保留频率历史。报文仍须竞争全局控制预算。 |
| 同内容有多份任务 | [授权表](src/ed2k/server/catalog.rs)最多登记 4096 个实例。同哈希且同大小只发一次查询、合并一条发布。任务、输出、暂停和分享策略仍独立。同哈希不同大小无法靠回复区分，拒绝同时登记。 |
| 读取来源 | `tracking.report()` 返回本任务当前的查询状态、回复时间、候选和发布状态。每次只接收当前会话中在途哈希的一条完整回复，最多 255 条记录。空回复与没有回复可区分。新一轮查询清除原结果。 |
| 连接来源 | 只对 `Endpoint::Direct` 调用 `tracking.connect(&peer, config, deadline).await`。读取和实际拨号均检查 Peer 策略、任务授权和会话代次。本机用户哈希和端口须与登录一致。Low ID 使用[同服回调](#e25-low-id-与-server-回调)，直接连接返回 `Capability`。 |
| 分片发布 | 控制器确认已持久化的校验片和分享授权后才发布。支持部分和完整标记。一个发布包至多 200 条，同时受 64 KiB 载荷和控制消息上限约束。两次文件发布至少间隔一分钟。保活的空文件列表不算发布。 |
| 暂停、删除和停止分享 | 单任务暂停或删除同时撤销两个方向。停止分享和达到倍率或时长目标仅撤销发布及上传。已发送的元数据无法保证从远端索引即时删除。`published` 表示当前仍有授权且已写完报文，不能证明服务器已收录。 |
| 大文件 | 超过 4,290,048,000 字节时须由服务器声明支持。查源使用零哨兵和 64 位长度，发布使用高低两个整数标签。旧服务器跳过该文件，其他记录仍可发布。未声明 Unicode 时将文件名中的非 ASCII 字符替换为下划线。 |

**协议边界**　`OP_FOUNDSOURCES` 和 `OP_FOUNDSOURCES_OBFU` 均按文件哈希关联，没有请求编号。若最后一个查询任务暂停或移除，旧授权立即失效。同哈希重新启用时先等旧回复收尾，最多等到原请求发出后 30 秒。早于请求开始的半帧、已撤销授权和旧连接结果不进入新任务。在同一 TCP 连接上，超出等待窗口且刚好落入后续同哈希查询的完整回复无法仅靠线格式判别新旧。候选始终需要独立的地址检查、Peer 握手和内容校验。

[查源与下载回环](tests/ed2k/server/discovery.rs)、[文件发布回环](tests/ed2k/server/publishing.rs)和[上游记录](docs/upstream-regressions.md#e22-ed2k-server-查源与发布)列出覆盖范围。此阶段未自动连接任意候选，未接入 UDP 查源、Low ID 回调、Kad2 或公网联调。

## E2.3.1 Kad2 节点与路由

[节点入口](src/ed2k/kad/mod.rs)使用独立的 Kad ID，路由表只放在内存中。调用方提供非零 ID、对外声明的 ED2K TCP 端口、最多 64 个 IPv4 引导端点和非阻塞地址策略。引导端点为空时仍可监听。内核不会下载节点名单，也不会沿用上次网络的路由。

| 操作 | 行为和边界 |
| --- | --- |
| `Node::bind(&handle, listen, settings)` | 每个引擎一个 UDP 端口，端口零由系统分配。绑定后可接收入站报文，只有显式查找才发起查询。离线、强制代理、关闭 P2P 或暂停 ED2K 时禁止绑定。 |
| `bootstrap(deadline)`、`lookup(target, deadline)` | 引导查找本机 ID。查找优先使用新鲜路由，没有可用应答时再尝试引导端点。按 128 位 XOR 距离返回至多 10 个直接应答节点，以及发包和超时次数。无路由返回 `NoRoute`，总截止时间包括本地等待。 |
| [迭代查找](src/ed2k/kad/search.rs) | 每个引擎最多并发查找 4 个不同目标，同目标重入返回 `Busy`。每轮最多保留 64 个候选，访问 32 个端点，同时探测 3 个。新节点必须先回答随机目标，再回答实际目标。验证报文带回的列表不参与扩展。 |
| [路由表](src/ed2k/kad/routing.rs)和 `contacts()` | 128 个距离桶，每桶至多 10 项。每个非回环 IP 至多 1 项，每个 /24 至多 10 项。30 分钟未刷新或连续两次有效超时后移出。第三方不能改写既有记录。本地接收排队、取消和总截止时间到期不会给远端记失败。 |
| [网络管理](src/network/kad.rs) | 端口占一个物理名额并保留回调容量。查询成功发出才计入拨号频率、并发和单 IP 上限。收发共用引擎的控制消息及字节预算，不计入文件正文或分享倍率。`network().usage()` 提供 `kad_bound` 和 `kad_queries`。 |
| 暂停、换网与关闭 | 单任务暂停不关闭共享节点。全局或 ED2K 暂停会等查询和收发排队退出，恢复后可在原端口重新查找。换网、离线、禁用 P2P 和切换代理使旧句柄永久失效。最后一个句柄释放时自动停止，`shutdown().await` 等待端口和额度释放。 |

[线格式与上游记录](docs/upstream-regressions.md#e231-kad2-节点与路由)列出兼容范围。[双节点与独立拼包](tests/ed2k/kad.rs)和[管理回环](tests/ed2k/kad/management.rs)只使用本机端口。本机保守声明 Kad2 版本 5。收发支持明文及 E2.3.3 的混淆封装，接收支持 zlib 压缩。地址策略同时检查引导、转介、收发和返回结果，使用公网节点时应拒绝本机和内网地址。

**当前边界**　应答能验证 UDP 往返。相同端点、相同目标的迟到应答仍可能与新查询重叠。不能据此认定对方身份、TCP 端口、本机公网可达性或文件持有情况。文件级授权和传输见下一节。

## E2.3.2 Kad2 直连来源与索引

[任务登记和调度](src/ed2k/kad/files.rs)与 [Server](src/ed2k/server/tracking.rs) 可以独立启用。两条路径共用任务的持久化进度、暂停状态和分享策略，各自拥有地址策略及可撤销的候选。没有自动下载节点名单、扫描端口或连接未经调用方选择的来源。

| 操作 | 行为和边界 |
| --- | --- |
| `node.track(&task, user_hash, allow).await` | 显式登记本机 ED2K 用户哈希和 TCP 端点审核函数。每个任务在同一节点只能登记一次。传入的用户哈希必须与后续 TCP 连接一致。仅登记不发送文件信息。 |
| `tracking.next(deadline).await` | 驱动循环每次取最早到期的一项，结果的 `action` 区分查源和发布。等待时不占拨号或传输名额。也可分别调用 `search` 和 `publish`，尚未到期返回 `RetryAt`。处理完毕后由上层继续调用，丢弃登记撤销授权。 |
| [查源](src/ed2k/kad/files/exchange.rs) | 文件哈希作为目标，查询带 64 位长度。最多并行请求 3 个近邻索引。每个索引最多接收 6 份结果，每份最多 50 条，首包后额外收集 150 毫秒。按用户及 TCP 地址去重，结果不超过引擎的来源上限和 256 项。成功查源间隔 5 分钟。 |
| `tracking.connect(&peer, config, deadline).await` | 只接入当前登记返回的 IPv4 直连类型 1 和 4。候选保留 5 分钟，实际拨号前复核授权与地址策略。TCP 握手核对该来源的 ED2K 用户哈希，文件仍由原传输驱动按片校验。暂停后再恢复不会复活旧候选。 |
| 发布与续期 | 部分文件必须已有落盘的校验片，完整文件需完成策略判定。直连发布的实际监听端口和用户必须在当前网络有 30 分钟内成功的入站握手。回环、内网、公网分别记录。[回调发布](#e26-kad-直接-udp-与-buddy-回调)另行核对服务状态。缺少可用路径时主动发布返回 `Capability`。不发送文件名。相同路径成功确认后 4 小时允许续发，失败或无回应退避 1 分钟。两种操作分别按文件限频。 |
| [网络与撤销](src/network/kad/tasks.rs) | 同一网络锁检查发包和任务授权。单任务暂停和删除撤销两个方向。手动停止分享及达到分享目标只撤销发布与上传。控制报文与其他协议竞争控制令牌，实际下载和上传走原有共享正文限速。 |
| `node.serve_sources(allow)` | 显式启用[内存索引](src/ed2k/kad/index.rs)，丢弃服务句柄停止。收录或回应前向实际 UDP 来源请求节点信息并验证随机目标，发布端口须与节点声明一致。只使用实测 IP 和 UDP 端口。最多 4 个并发验证、256 个文件、每个文件 32 个来源、每个文件每个 /24 至多 8 个来源。记录保留 5 小时，访问时清理。 |

[三内核回环和授权测试](tests/ed2k/kad/files.rs)在本机分别运行发布者、索引和下载者，三者都不启动 Server。[独立组帧](tests/ed2k/kad/files/packets.rs)另测大文件、分包、过期、错误 ID 和应答归属。参见[上游依据与未验收项](docs/upstream-regressions.md#e232-kad2-直连来源与索引)。

**当前边界**　发布回执只说明对端给出了匹配的确认。停止分享立即撤销本地权限，远端记录可能保留到过期。随机目标能检查 UDP 往返，无法认证是谁发布了某条记录。入站 TCP 证据也只覆盖已观测路径。要求强制混淆的来源按 [Peer TCP 策略](#e271-ed2k-peer-tcp-混淆)处理。本机回环尚不能说明公网来源命中率或独立客户端兼容性。

## E2.3.3 Kad UDP 混淆与主动可达性

[UDP 收发](src/ed2k/kad/rpc.rs)按实际报文长度竞争共享控制令牌，包含混淆头和填充。[报文封装](src/ed2k/kad/envelope.rs)支持节点 ID 和接收方校验值两种形式。仅知道引导地址时可先明文取得节点信息。对方声明 Kad 6 及以上后，主动查询使用混淆，不能靠明文回复完成。仅在匹配在途请求且通过校验后缓存返回值，按节点 ID 和实际 UDP 端点隔离，最多 1280 项、有效 30 分钟。零接收方校验值只用于首次接触，不能完成混淆请求或直接操作索引。

两个方向的[主动测试](src/ed2k/kad/probe.rs)由调用方分别触发。需使用与同一节点文件登记一致的 ED2K 用户哈希、实际 TCP 监听端口及本次对端的预期用户哈希（未知时为 `None`）。探测连接没有文件权限。

| 操作 | 证据和限制 |
| --- | --- |
| `node.reachability()` | `tcp` 与 `udp` 各自返回 `Unknown`、`Checking`、`Reachable(Observation)` 或 `Inconclusive`。初始和证据过期时未知，超时不能断定受阻。已有成功记录在原 30 分钟有效期内保留，重新检查不会续期，除非再次成功。 |
| `node.check_tcp(via, config, deadline).await` | 选择已经通过混淆往返的 Kad 7 及以上路由节点。要求本轮带校验值的地址报告、实际回连、匹配的 ED2K Hello 和确认。对方报告的 IP 只作观察值，不自动修改监听地址。成功可满足同一网络、地址范围、用户和端口的直连发布条件，文件与分享授权仍需逐项满足。 |
| `node.accept_tcp_check(stream)` | 在现有 TCP 监听循环中先交给此入口。来源 IP、监听端口、在途请求和入站额度匹配才接管，返回 `Err(stream)` 时由普通接入流程继续处理。对方按版本选择 UDP 确认或 TCP 确认，任一确认都不能代替握手。 |
| `node.check_udp(witness, config, external, deadline).await` | `witness` 是另行批准的 **TCP** 地址。对方须声明 Kad 6 及以上和 UDP 端口。地址策略同时检查两者。经 TCP 请求对方给本机 UDP 端口和可选外部端口发包，`None` 仅检查本机端口。只接受本轮票据、来源端点、请求端口均匹配且无偏差标志的回复。普通 UDP 往返不会获得入站资格。 |

[状态管理](src/ed2k/kad/probe/state.rs)每个方向只允许一轮，实际发出请求后重试间隔 60 秒。超时取调用截止时间、连接和握手时限中的最早值，最长 5 秒。最近 10 分钟主动发过 UDP 的 IP 不作为独立 UDP 观察者，记录达到 2048 个且有遗漏时保守拒绝。[网络层](src/network/kad.rs)在请求发完后释放探测用 TCP 连接，等待 UDP 回复期间不占拨号名额。协议或全局暂停撤销在途检查，换网后旧句柄、票据、缓存和证据失效。

[上游问题与取舍](docs/upstream-regressions.md#e233-kad-udp-混淆与主动可达性)列出参考实现和互通限制。[回环报文测试](tests/ed2k/kad/probes.rs)和[撤销与索引测试](tests/ed2k/kad/probes/lifecycle.rs)仅验证本地路径。混淆不提供对端身份认证。未启用根据陌生 UDP 请求外拨 TCP 的服务，也未自动选择公网观察节点或执行 NAT 打洞。

## E2.4 来源交换与队列重询

1. 持有 [task.source_exchange(config, allow).await?](src/ed2k/sx/mod.rs) 返回的登记后，新连接才声明 SX2 与基础 SX1。登记绑定本机用户和 TCP 端口。调用方负责筛选允许交换的端点，公网使用时应拒绝回环及内网。丢弃登记停止交换并撤销此前的 SX 候选。普通文件传输可继续。
2. [task.candidates(config, server, kad)](src/ed2k/sources.rs) 可传入 `Some(&server_tracking)`、`Some((&kad_tracking, &report))`，两个参数均可独立省略。批量发现通常让 `config.expected_user` 为空。按同任务 IPv4 直连地址去重，`origins()` 复查仍有效的渠道。调用 `candidate.connect(deadline).await` 才会竞争拨号额度。握手始终执行调用方指定的用户约束。优先选择要求混淆、其次能发起混淆的有效记录。条件相同时依次选取 Kad、Server、SX。用户和能力与选中来源绑定。握手中失效时终止本次连接。握手声明无法证明对端真实身份。
3. [来源交换](src/ed2k/sx/session.rs)区分收到的线索与亲自建立的连接。线索有效期 30 分钟，最多保留网络来源上限与 256 中较小的数量。仅在拥有上传授权时，向同文件邻居返回仍连接且已接受供片请求的直连来源。仅实现独立报文，不自动外拨或转发第三方列表。
4. [task.queue_positions()](src/ed2k/queue.rs) 返回当前任务实例的内存快照。排队等待不占正文窗口。TCP 在 15 分钟后重询，收到排名不会推迟重询。断线保留冷却时间，重连必须重新取得授权。暂停、换网和任务结束撤销旧排名。记录在下次重询时间过去一小时后不再展示。上传侧收到重复请求只刷新已有名次。
5. 对已断开且握手支持 UDP 重询的来源，显式调用 [task.reask_udp(position, allow, deadline).await](src/ed2k/queue/udp.rs)。同时检查原 TCP 与 UDP 地址，使用控制报文、连接和拨号预算。成功应答后等下一轮。若已发送但未获有效回复，20 秒后允许上层尝试 TCP，同一记录的 UDP 冷却仍为 15 分钟。取得发现额度后最多等待 10 秒，同时受全局尝试时限约束。调用方截止时间包含申请额度的等待。

[上游实现与回归依据](docs/upstream-regressions.md#e24-ed2k-来源交换与队列重询)列出了版本和字节序差异。当前 UDP 重询仅实现客户端，使用临时端口，不声明常驻 UDP 重询服务。同公网 IP 下若对方无法区分多个排队者，可能无回复。尚未验证发布版客户端的端口匹配行为。原始 Low ID 仍留在 Server 报告，不映射为可直连 IP。可选身份识别见 [E2.8](#e28-ed2k-secureident-v1)，完整客户端互通留给 T2。

## E2.5 Low ID 与 Server 回调

同一 Server 上，本机 High ID 可以请求 Low ID 来源回连下载。本机 Low ID 可以显式响应邀请，为指定任务上传已验证数据。文件正文沿用[同一传输会话](src/ed2k/session.rs)，分享策略和动态令牌与直连相同。

| 入口 | 调用规则 |
| --- | --- |
| [请求下载](src/ed2k/server/callback.rs) | 从 `tracking.report()?.peers` 选择 `Endpoint::LowId`。调用 `tracking.callback(&peer, config, deadline, incoming).await`。双 Low ID 返回 `BothLowId`。服务器、会话代次、任务查询授权及本机登录身份必须有效。 |
| 监听器交接 | 上层传入产出 `io::Result<TcpStream>` 的 future，例如独占监听器时可传 `async { listener.accept().await.map(\|(s, _)\| s) }`。只在 0x1c 写完后轮询，交接一个尚未读取 Hello 的新连接。共用监听器时由上层分派，不能将旧连接排队交给下一次尝试。 |
| [握手核对](src/ed2k/hello.rs) | 本机监听端口与登录一致。对端实际地址及声明的监听地址都要通过任务策略。先核对 Low ID、原服务器、TCP 端口及可选预期用户，再发送 HelloAnswer。用户哈希仍是对端声明。回连临时地址不进入 SX 和断线重拨队列。 |
| [接受上传邀请](src/ed2k/server/invitation.rs) | 只在 Low ID 且任务仍允许分享时调用 `tracking.wait_callback(until).await`。0x35 不带文件哈希，同一客户端同时允许一个等待者。检查 `offer.address()`、`offer.user()` 后调用 `offer.serve(config, deadline).await` 或丢弃。邀请时限覆盖握手，传输另受 deadline 约束。未登记的邀请不缓存，不自动拨号。 |
| [额度和取消](src/network/planner.rs) | 成功准入才发送回调。等待占任务通道、连接和拨号额度，不占正文名额。Server 信令走共享控制预算。回连按实际 IP 检查入站额度，握手完成后只计一个物理连接。暂停、删除、换网、改 ID 或放弃 future 撤销等待。 |
| 失败隔离 | 同一 Server 和 Low ID 只允许一次活动登记。发出后在同一 Client 内抑制重复请求 60 秒，仍在活动时返回 `Busy`，静默期内返回 `RetryAt`。失败只记录在该路径，其他直连候选继续可用。没有独立请求编号的失败通知不取消新请求。 |

[双引擎回环](tests/ed2k/server/callback.rs)与[生命周期测试](tests/ed2k/server/callback/lifecycle.rs)覆盖双 Low ID、错误身份、半帧、地址撤权、迟到连接和共享预算。见[上游复核](docs/upstream-regressions.md#e25-ed2k-同服回调)。60 秒是本地重试策略。协议无法区分静默期后身份字段完全相同的新旧回连。仍需在 T2 验证独立客户端和公网环境。

## E2.6 Kad 直接 UDP 与 Buddy 回调

Kad 查源结果将可直连的 `peers` 和需要回连的 `callbacks` 分开。同一用户可同时保留两种回调路径。类型 6 需要直接回调能力位，类型 3 和 5 需要有效的 Buddy 端点与非零 ID。两类结果合计最多 256 项，仍受引擎来源上限约束。

| 入口 | 使用条件与行为 |
| --- | --- |
| [请求回连](src/ed2k/kad/callback.rs) | 用 `candidate.path()`、`peer()` 和 `target()` 分别检查路径、预期来源和实际 UDP 信令目标。下载端需要在同一地址范围有本机用户和端口的 TCP 入站证据。调用 `tracking.callback(&candidate, config, deadline, incoming).await`，发包后再接收上层交付的未读 Hello 连接。核对实际 IP、本机端口、声明端口和用户后应答。 |
| 失败与重试 | 同一节点上，相同用户或相同来源 TCP 端点只允许一次在途回调。发包后按用户和路径冷却 60 秒。直接 UDP 超时后，上层可以立即选取仍有效的 Buddy 候选。禁止将回调记录的 TCP 地址用于直接拨号。 |
| [接收直接 UDP 邀请](src/ed2k/kad/invitation.rs) | 分享端调用 `tracking.listen_callbacks(until)`。发布类型 6 还要有同一地址范围的 UDP 探测证据，实测端口须与本地 UDP 端口一致。按来源 IP 冷却 60 秒，截断包也受限。 |
| [委托 Buddy](src/ed2k/kad/buddy.rs) | 通过 `tracking.buddy(via, config, deadline).await` 选择路由表中已验证的节点。核对协商结果及 TCP 握手后才发布。转发必须匹配 Buddy ID 和文件。控制连接每 10 分钟发一次 Ping，25 分钟未收到有效消息即停止服务。 |
| 审核上传邀请 | 两种监听器都调用 `listener.next(deadline).await`。上层审核 `offer.address()` 及 `offer.user()`，决定调用 `offer.serve(config, deadline).await` 或丢弃。Buddy 转发不带请求方用户哈希。邀请最长有效 60 秒，队列最多 4 条。未批准的邀请不会触发拨号。 |
| [发布与撤销](src/ed2k/kad/files.rs) | 优先发布有证据的 TCP 直连来源。没有直连证据时检查当前回调服务。探测或登记变化会唤醒等待中的 `next`。相同路径成功后 4 小时续发，切换路径至少间隔 1 分钟。暂停、删除、停传或丢弃监听器会撤销对应服务与待处理邀请。 |

[三种回调](src/ed2k/callback.rs)共用连接准入、交接和失败记录。信令竞争共享控制令牌，回连成功后通过原 TCP 文件会话传输，继续执行任务的分享策略、校验和动态限速。Buddy 只协助建立连接，不经手文件正文。

**当前边界**　每个 Kad 节点同时为一个任务登记一种回调服务。上层分派入站 TCP 并选择后备路径。当前只实现标准 Buddy 客户端，未开启第三方代转、旧版 Buddy ID 布局兼容或公网打洞。[直接回调与路径切换测试](tests/ed2k/kad/files/callback.rs)和[协商与保活测试](tests/ed2k/kad/files/callback/buddy.rs)在本机回环运行。独立客户端与公网 NAT 仍待验证。参见[上游复核](docs/upstream-regressions.md#e26-kad-直接-udp-与-buddy-回调)。

## E2.7.1 ED2K Peer TCP 混淆

在 [ed2k::Config](src/ed2k/mod.rs) 的 `crypt` 字段指定 [PeerCrypt](src/ed2k/obfuscation.rs)。已有结构体字面量需要补上 `crypt: Default::default()`。该选项只作用于 Peer TCP，包括回连、探测连接和 Buddy 控制连接。Kad UDP 和服务器传输分别协商。

| 策略 | 入站 | 主动连接 |
| --- | --- | --- |
| `Disabled` | 仅普通 Hello | 普通 Hello。来源要求混淆时在拨号前返回 `Capability` |
| `Supported`（默认） | 普通或混淆 | 对方请求混淆并且已知用户时主动混淆。缺少必要身份时拒绝强制模式 |
| `Preferred` | 普通或混淆 | 已知用户且来源声明支持时主动混淆。没有能力字段且显式指定用户时也尝试混淆 |
| `Required` | 仅混淆 | 只发起混淆连接，未知目标用户时在拨号前返回 `Capability` |

- **来源与身份**　手动连接用 `expected_user` 指明接收方。Server 扩展查源、Kad 和 SX 从本轮有效来源取得用户及连接选项。`node.track(...)` 默认通告支持，其他入站策略用 `node.track_with_crypt(&task, user_hash, allow, crypt)` 登记。调用方应使发布、监听、批准回连的策略一致。无论是否混淆，都要重新校验 Hello 用户和文件内容。混淆不能证明身份。
- **回调**　Server 扩展邀请与直接 UDP 邀请可以携带目标用户和选项。标准 Buddy 转发没有请求者哈希。仅知道 Buddy 身份时，强制模式拒绝外拨。Buddy 控制连接与文件传输分别协商，互不借用身份。
- **数据与资源**　协商在原连接许可、控制预算和握手期限内完成。接收端最多读取 255 字节填充，发送端随机填充 0–15 字节。协商错误终止该连接，不重拨明文。Hello 和后续帧共享连续的方向状态。正文仍通过[共享传输窗口](src/transfer/mod.rs)和[动态限速](src/bandwidth.rs)，控制和压缩正文分别记账。
- **验收范围**　[独立组帧](tests/ed2k/obfuscation.rs)覆盖填充、拆包、粘包、短写边界、压缩传输、限速热改及取消。[上游复核](docs/upstream-regressions.md#e271-ed2k-peer-tcp-混淆)列出固定向量、回调与多来源测试。现有 Server 普通查源结果不含用户哈希。真实发布版客户端和公网互通留给 T2。

## E2.7.2 ED2K Server 混淆与扩展查源

原有 `server::Client::start(&handle, settings)` 继续用明文连接 Server，登录时默认声明 `PeerCrypt::Supported`。用 [Client::start_with_policy](src/ed2k/server/mod.rs) 独立设置传输方式和本机 Peer 能力。下例中 `server` 是 `settings.servers` 中已批准的常规地址，`port` 是同一 IP 上另行批准的混淆端口，类型为 `NonZeroU16`。

```rust
let policy = server::Policy {
    obfuscated_ports: [(server, port)].into(),
    require_obfuscation: true,
    peer_crypt: config.crypt,
};
let client = server::Client::start_with_policy(&handle, settings, policy).await?;
```

| 配置或事件 | 内核行为 |
| --- | --- |
| Server 端口 | 已登记映射的地址只拨混淆端口。强制模式要求所有地址均有映射。非强制模式允许列表中其他未映射的 Server 走明文。未知地址、重复目标或占用另一常规地址的映射在启动前返回 `InvalidInput`。每次拨号前对常规地址和实际地址执行 `allow`。 |
| 协商和状态 | 新增 `State::Negotiating`。连接、协商、登录及等待首个 ID 共用截止时间。失败只对该目标退避，不重拨其明文端口。连接状态和退避显示实际拨号地址。在线后 `session.remote` 和 `session.obfuscated` 表示实际连接，`session.server` 保留 Hello 和 Low ID 所需的常规地址。 |
| 预算和取消 | [传输层](src/ed2k/server/transport.rs)在拨号前检查控制预算能否容纳上行 98 字节及下行 96 字节。实际握手、填充、登录和后续命令均申请共享控制令牌。暂停撤销连接和排队，恢复后使用新密钥。对端指定的填充长度仍受单条预算约束。 |
| Peer 策略 | `peer_crypt` 影响登录声明和查源选择。设为 `Required` 或 `Disabled` 时，使用这份登记拨号或回调必须传入一致的 `config.crypt`，否则返回 `Conflict`。Server 混淆和 Peer 混淆可以分别要求。 |
| 扩展查源 | 本机启用 Peer 混淆且服务器声明支持时发 `0x23`，其余发 `0x19`。按实际回复解码 `0x42` 或 `0x44`。[Peer](src/ed2k/server/tracking.rs) 的 `user_hash()` 和 `crypt_options()` 在普通记录中均为空。握手前检查显式指定的用户，直连与回调均复核本次来源，强制混淆不得降级。 |

[上游复核](docs/upstream-regressions.md#e272-ed2k-server-混淆与扩展查源)列出了首包长度、选项位和旧服务器回复差异。[独立服务端](tests/ed2k/server/obfuscation.rs)验证握手与故障切换，[双内核测试](tests/ed2k/server/extended.rs)验证扩展来源到文件校验。当前范围为 IPv4 TCP。混淆不提供身份认证。发布版 eMule、aMule 与公网服务器互通仍待 T2 验证。

## E2.8 ED2K SecureIdent v1

默认不创建身份文件，也不通告签名能力。需要跨重启保留同一个 ED2K 用户时，在启动 Server、Kad 或建立文件连接前显式启用。传入应用私有目录中的绝对路径，身份文件须与下载输出分开。将返回值同时用于 Peer 的 `config.user_hash`、Server 的 `settings.user_hash` 和 Kad 文件发布。

```rust
let user = ed2k::enable_secure_ident(&handle, private_dir.join("ed2k-identity")).await?;
config.user_hash = user;
settings.user_hash = user;
```

- [本机身份](src/ed2k/ident/key.rs)只在指定文件缺失时创建，先写入临时文件、同步，再以不覆盖方式发布。密钥按 ED2K 专用格式保存在本机，文件本身不加密。Unix 拒绝组或其他用户可访问的文件。文件损坏时返回错误并保留现场。每个引擎只启用一个路径，重新启动后仍需显式启用。
- [能力和会话](src/ed2k/ident/mod.rs)只在本机用户匹配、双方 Hello 均包含 v1 时开始。直连、Server 回连和 Kad 回连共用文件会话。每次连接重新挑战，公钥和签名走共享控制预算。只支持 v2 或不支持识别的对端可以继续普通传输。Kad 探测和 Buddy 控制连接不通告此能力。
- [状态查询](src/ed2k/task.rs)使用 `task.peers()` 返回的来源调用 `task.identification(source)`。连接存续期间区分 `Unavailable`、`Pending`、`Verified(CreditId)`、`Failed`。断开后返回 `None`。只有验签成功才给出当前本机、对端用户与公钥共同确定的信用索引。新连接重新证明，失败不继承。没有积分库、额外上传优先级或自动合并节点。
- **兼容范围**　传统 384 位 RSA 与 SHA-1 仅供旧协议互通。任何识别结果均不能授权账号、服务辅助打洞、文件访问或跳过内容校验。未实现 SecureIdent v2、旧式 MuleInfo 身份协商、旧密钥和信用文件导入。此裁剪与 BT v2 无关。

[回环与重启测试](tests/ed2k/ident.rs)验证信用隔离、暂停、异常帧及混淆连接上的双向证明。[上游依据与回归](docs/upstream-regressions.md#e28-ed2k-secureident-v1)记录版本选择和独立签名样本。E2 的本机验收还包括[只用 Server 查源下载](tests/ed2k/server/discovery.rs)、[只用 Kad 查源下载](tests/ed2k/kad/files.rs)和[双 Low ID 的明确失败](tests/ed2k/server/callback.rs)。尚未与发布版 eMule、aMule 或公网节点实测。

## T1 三路下载与两路上传

[混跑测试](tests/mixed.rs) 使用一个持久化内核、同一磁盘编号、三个下载名额和两个上传名额。[五条回环 TCP 连接](tests/mixed/peers.rs) 分别承载 HTTP、BT、ED2K 下载，以及 BT、ED2K 反向取数。先通过真实协议收取并提交首个有效单元，再让三个来源同时发送末块，两个独立对端分别请求下载中的已验证分片。HTTP 续传核对强 ETag 和请求区间。各块长度均为 16 KiB，关闭 ED2K 上传压缩以便逐字节对账。

- [竞争和热更新](tests/mixed/rates.rs) 先观察所有正文等待者，再调整方向与合计速率。把 ED2K 单任务下载暂时限制为 1 B/s，其他四路可在共享上限内继续传输。撤销任务上限后，原连接继续接收末块。测试按单调时间检查令牌上界，核对已结算和已预扣字节。最终核对协议、方向、合计用量、对端实际所收数据、分享累计值和三个输出文件。
- [暂停、恢复和删除](tests/mixed/control.rs) 依次暂停 BT 协议、彻底删除 ED2K 任务和暂停 HTTP 任务，分别验证其他方向和任务仍在等待。恢复 BT 和 HTTP 后只传缺失块。ED2K 在同路径重建后使用新的任务编号，旧编号不能再读已撤销的内容。另测全局暂停同时撤销活跃请求和窗口等待者。
- 运行中使用 `handle.bandwidth().waiting(scope)` 查询各作用域等待正文令牌的 I/O 数。已获批但待结算的字节见 `usage(scope).held`，等待资源窗口的请求数见 `handle.window_usage().waiting`。这三项分别统计，不能互相替代。收尾时还要检查磁盘作业、连接、通道、控制消息和活动名额均已归还。
- [BT 和 ED2K 共用的写入层](src/network/direct/writer.rs) 保证帧头与正文按序发送，短写时只扣实际发出的正文。等待本地令牌或写锁受会话总截止时间约束。BT 上传排队期间可以继续接收消息，已发出的反向下载请求仍有独立响应时限，见[超时测试](tests/bt/control.rs)。

在本目录运行 `cargo test --locked --release --test mixed -- --nocapture` 可复现。以下是本机 macOS 单次 Release 回环记录，计时从热改限速开始，排除首片准备和关库时间。

| 验收项 | 配置 | 观测结果 |
| --- | --- | --- |
| 三路下载 | 合计下载上限 24 KiB/s | 48 KiB 用时 2.002 秒 |
| 两路上传 | 合计上传上限 12 KiB/s，BT 空闲上限 1 秒 | 32 KiB 用时 2.672 秒，两份内容均完整 |
| 窗口刚好容纳五块 | 80 KiB、5 个请求、5 个磁盘作业 | 同时占用 80 KiB，五路均在等待正文令牌 |
| 窗口只能容纳四块 | 64 KiB、5 个请求、5 个磁盘作业 | 同时占用 64 KiB，第五路等待窗口，全局暂停后全部释放 |

窗口字节只统计内核托管的正文缓冲。本机独立测试进程的峰值 RSS 见[资源和连接验收](docs/upstream-regressions.md#资源和连接验收)。长时间内存趋势、操作系统套接字缓冲、跨平台吞吐和长时间公网混跑由 T2 另测。以上参数只用于验收。

## 离线验收与边界

[覆盖率与回归测试](docs/coverage.md)记录测试分组、修复前后的断言以及剩余缺口。安装与项目 Rust 版本匹配的 `llvm-tools-preview` 并准备好 Cargo 依赖后，在仓库根目录运行 `python3 scripts/coverage.py`。该脚本在独立目录构建，生成 `target/coverage/default/index.html` 和 `summary.json`、`summary.md`。本机具备参考客户端时使用 `--include-ignored`，完整报告位于 `target/coverage/full/`。

[任务](tests/tasks.rs)、[控制器](tests/controller.rs)、[正文竞争](tests/bandwidth.rs)、[控制消息](tests/control.rs)和[窗口](tests/windows.rs)使用模拟驱动、内存流、虚拟时间及多线程运行时。测试覆盖同任务 100 个来源、每秒 1 字节下的带权竞争，以及四线程上 96 个来源的并发收尾。测试参数只用于构造负载。

[持久化测试](tests/persistence.rs) 使用临时 SQLite 库和实际文件，与[存储单测](src/storage/database/tests.rs)共同覆盖旧库升级、失败回滚、未完成命令丢弃及重启后的进度恢复。[调度恢复回归](tests/storage/recovery.rs) 验证重启和排队期间保留数据库进度、实际调度时纠正缺失文件的位图、存在的文件沿用已提交进度。尚需跨平台和真实断电测试。

[存储测试](tests/storage.rs) 覆盖跨文件短片、零长输出、未知长度流、权限与归属损坏、预读撤销、限速等待、两种删除和建档及清理中断恢复。ED2K 使用实际 MD4 校验，BT v2 Merkle 证明与混合布局由 B2 和 B3 验证。

[网络测试](tests/network.rs) 通过内存驱动、模拟协调服务、虚拟时钟与四线程运行时，验证连接复用、权限隔离、并发拨号、回调、失败回退和撤销。N1 验收的是管理逻辑与驱动契约。H1 已接入真实 TCP、DNS 与 TLS。B1–B4 已接入双向 TCP，覆盖 BT v1、纯 v2、混合种子及 MSE/PE。B5.5 已接入双向 µTP。E1 已接入 ED2K 双向 TCP 传输。代理握手和可信身份校验留给后续驱动。未部署协调服务，未验证公网 NAT 穿透，现有 App 保持不变。

[HTTP 测试](tests/http.rs) 仅在本机 `127.0.0.1` 的临时端口运行。测试证书及私钥专供回环服务，默认信任集拒绝该证书。显式信任后，IP 匹配时成功，主机名不匹配时仍会拒绝。[续传测试](tests/http/resume.rs) 覆盖暂停重启、复用已有前缀、文件缺失、表示变化及 SQLite 撤销事务故障。[传输测试](tests/http/wire.rs) 覆盖分帧、重定向、限速热改、超时和删除收尾。尚未验证公网服务器及跨平台互通。

[BT 测试](tests/bt.rs) 在本机回环地址用手写对端逐帧检查，也用独立内核实例互传。覆盖[元数据拒绝条件](tests/bt/metadata.rs)、[双向传输与断点故障注入](tests/bt/exchange.rs)、[取消与恢复](tests/bt/control.rs)、[多对端选片与动态限速](tests/bt/concurrency.rs)。与独立 libtorrent 进程的 B4、B5.1、B5.3、B5.4 和 B5.5 互通范围见上文。完整客户端、跨平台、公网性能和长时间做种留到 T2。

[ED2K 测试](tests/ed2k.rs) 在本机回环地址使用独立构造的 TCP 报文和两个内核实例。覆盖[哈希边界、恢复断点、同连接双向传输、坏片和重启续传](tests/ed2k/integrity.rs)、[首项暂停、断线接手、队列取消、三倍停传和压缩互传](tests/ed2k/peers.rs)、[大文件偏移、压缩错误、低速和限速热改](tests/ed2k/blocks.rs)。尚未与独立发布的 eMule 或 aMule 实例互通，未验证公网环境。

K8 的管理与持久化回归已通过。M1、H2、B2–B5、E2.1–E2.8、A1.1 和 A1.2 的本机验收已完成。API 5 接入后的回归范围见[任务生命周期实施与验收](docs/task-lifecycle-implementation.md)。发布前的跨平台、独立客户端和长时间混跑验收见 T2。

推送和 PR 不触发工作流。手动发布时，九个目标全部构建并通过[产物验证](native/README.md#actions)后才会发布。需要检查格式、Clippy、文档或运行回归测试时，在仓库根目录执行以下命令。常规测试默认跳过 8 个依赖本机独立 libtorrent 的互通用例，以及两个需手动指定输入的原生下载测试。

```sh
cargo fmt --all --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo test --workspace --locked
cargo test --workspace --release --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
python3 -B -m unittest discover -s scripts -v
```
