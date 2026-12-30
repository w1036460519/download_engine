# 新下载内核的 Flutter 联调包

启动、部署和联调见[网关说明](../docs/gateway.md)。使用配套的原生库和 Flutter 客户端。

**目录**　`document_path` 为当前客户端独占的应用文档目录。任务库位于 `application/db/tasks.sqlite3`，Flutter 日志位于 `application/logs/`，内核日志位于 `application/rust-logs/`。库中可能含链接和 Tracker 访问参数，须保护整个私有目录。用户下载文件写入获准目录，新的 BT 跨文件片写入私有的 `application/.parts/`。

**旧库处理**　[应用入口](../src/storage/trial.rs)初始化空库或重开当前 [v10 任务库](../src/storage/schema.sql)。本内核的 v7、v8 和 v9 在[独占事务](../src/storage/database/migration.rs)中升级，保留已提交的任务、来源、托管进度和 BT 站点快照。旧非托管单文件保留路径，原独立断点不再使用。固定路径上的旧引擎 v1–v4 库必须通过版本、表和外键检查，才能在独占事务中替换旧表。旧任务不迁移。遇到未知结构、路径别名或无法独占的数据库时启动失败。其他位置的旧试用库、用户下载文件和种子原件保持原状。

**启动与调度**　打开库时加载 SQLite 快照。在线启动时 Rust 进入调度，`start_offline: true` 时等允许上线后再调度。Rust 从已提交的任务输入和清单恢复需要运行的驱动。命令队列与回执只在本次运行中有效，重启不重放命令。查看列表、恢复已有清单的来源和排队时不检查已登记输出。只有实际调度下载或分享时才检查文件是否存在。未再调度的已完成 HTTP 任务保留原进度。

## 公开 BT 样本验收

[手动测试](src/api/tasks/bt_download/samples.rs)仅在测试构建中包含。准备 UTF-8 的 `magnet.txt`（每行一条公开磁链）或公开的 `.torrent` 文件。M01 对应第 1 行，T01 对应按文件名排序后的第 1 个种子。相同哈希组合标为同组。通过原生管理接口添加时仍遵循 BT 的判重规则。仅在已确认可以公开发现的资源上启用联网，磁链在元数据到达前无法判断私有性。

从 Rust 仓库根目录执行。第一条只解析。第二条会向公网 Tracker、DHT、Peer 发送正常协议数据，参与者可看到公网地址和资源标识。`cargo --offline` 仅控制包管理器。

```sh
export KERNEL_BT_SAMPLES="/path/to/public-samples"
cargo test --offline --locked -p download-kernel-native --lib public_samples -- --ignored --nocapture
KERNEL_BT_ONLY=M01 KERNEL_BT_PUBLIC=default KERNEL_BT_SECONDS=100 DOWNLOAD_KERNEL_BT_LOG=1 \
  cargo test --offline --locked -p download-kernel-native --lib public_samples -- --ignored --nocapture
```

- `KERNEL_BT_PUBLIC=default` 使用原生 TCP 优先策略，`utp` 只让 Peer 使用 µTP。省略此变量只解析。样本编号可用逗号分隔，省略 `KERNEL_BT_ONLY` 将每次并行两项。追踪连接时每次指定一项，避免独立内核的任务编号相同。
- 默认观察 100 秒，可设为 1–300 秒。采样器只选择授权范围内最大的非空文件，关闭入站、正文分享和完成后的通告，下载正文限 128 KiB/s。约每 250 毫秒检查一次 12 MiB 正文停止阈值，允许少量在途数据，控制流量单列。临时任务库和文件在正常退出时清理。
- `BT_SAMPLE` 记录采样时的正文收发量、首片时间和写入进度。`BT_STOP` 记录禁网后的资源占用和流量。请用 `verified` 判断获得的有效内容，用握手与交付日志定位未能下载的阶段。

### 公网生命周期回归

在上述联网命令中另设 `KERNEL_BT_CYCLE=1`。首次运行按原生策略或指定的 µTP 传输方式，复用样本里的地址检查 Tracker 去重，下载中把全局限速从 128 KiB/s 调为 64 KiB/s 再恢复。收到写入或用掉一半观察时间后开始 8 秒限速观察，随后暂停，留 1.2 秒收尾，检查 2 秒静默窗口，再恢复。首次最多约 8 MiB。过短的观察时间或提前下载完成可能无法覆盖暂停。

第一次禁网检查空闲资源和 1 秒内流量，关库后按原始入口、元数据和授权路径重开。第二段强制 MSE，时长为首段的一半且最多 90 秒，正文停止阈值约 4 MiB，结束后仅清理临时任务。用 `BT_PAUSE`、`BT_OFFLINE`、`BT_RESTORE` 和 `BT_PURGED` 核对各阶段。`BT_SAMPLE.peak` 为轮询观察到的峰值。只在同一次启动内比较累计计数，恢复前后不能重复计算已验证字节。未遇到所需对端或异常时登记未覆盖。

## Actions

- **Test Download Kernel** 包含共用的只读编译步骤。手动运行时执行 Python 单元测试、Rust 格式检查、Clippy、工作区测试和五个桌面目标的动态库冒烟测试，不上传产物。
- **Build Download Kernel** 只手动触发。默认构建 all（九个目标），也可只选一个平台。调试构建沿用优化编译，不创建 Tag 或 Release。Linux、Windows、Android 各分 ARM64 和 x64。macOS 与 iOS 模拟器分别为双架构通用库，iOS 真机为 ARM64。
- 正式发布前更新 [Cargo.toml](../Cargo.toml) 中的 `workspace.package.version`，用 Cargo 同步并提交 `Cargo.lock`。发布完成后，Flutter 项目将 `.engine-version` 更新为对应的三段版本号。
- 仅当选择 all 且勾选发布正式版本时才发布。Actions 临时产物保留 3 天。每份产物是一个压缩包，例如 `download-kernel-macos-universal.dylib.tar.gz`。正式版附件名为 `kernel-v0.1.2-macos-universal.tar.gz`，包内只有同名平台的原生库。
- 两个工作流只缓存 Cargo 下载的依赖。构建不依赖测试结果，建议先测试同一提交。打包全部通过后，发布作业校验九个包，上传草稿并核对 SHA-256。失败可重跑同一提交，草稿附件会覆盖。已发布的版本不覆盖，其他提交遗留的草稿需要手动处理。
- 只有发布作业具有写权限。同版本发布排队，`kernel-v*` 不修改 Latest 标记。
- Actions 每次构建和冒烟测试都会更新 Rust stable，依赖仍按 `Cargo.lock` 锁定。平台工具优先使用 Runner 上已安装的最新稳定版。自动跟随 SDK 的最低部署版本可能会改变兼容范围，发布前请核对构建日志。
- Apple 打包使用自托管 Mac，桌面冒烟测试使用 macos-latest。两者均使用 xcrun 当前选定的 Xcode。macOS、iOS 真机和模拟器分别读取 SDK 的最低部署版本。自托管 Mac 升级 Xcode 后用 `xcodebuild -version` 确认当前版本。
- Android 优先使用 `ANDROID_NDK_LATEST_HOME`，本地也可设置 `ANDROID_NDK_HOME`。编译和链接使用所选 NDK 在 `meta/platforms.json` 声明的最低 API。
- Linux x64 和 ARM64 统一以 glibc 2.17 为兼容基线。本地需先安装 binutils 和 `python3 -m pip install cargo-zigbuild`（包含 Zig），再运行对应的构建命令。脚本用 `readelf` 检查动态库的符号版本，超过上限时停止打包。宿主应用、内核和其他动态依赖仍需单独验证。
- 本地从仓库根目录执行 `python3 -B scripts/build_native.py macos-universal`。需先安装对应 Rust targets 和 SDK。输出在 `target/package/`。桌面目标追加 `--smoke-only` 可单独实测动态库，跳过打包。iOS 包按每个目标架构链接最小 C 宿主，Android 包核对动态导出符号。移动包仍需真机或模拟器联测。
- 在 Linux 或 macOS 上本地构建 Android 时，将 `ANDROID_NDK_HOME` 指向 NDK 版本目录，安装 `aarch64-linux-android` 和 `x86_64-linux-android` 两个 Rust 目标。分别运行 `python3 -B scripts/build_native.py android-arm64` 与 `python3 -B scripts/build_native.py android-x64`，生成的库可在 `target/package` 查看。
- Windows 在对应架构的 [Visual Studio 开发人员命令提示符](https://learn.microsoft.com/zh-cn/cpp/build/building-on-the-command-line)中执行 `python -B scripts/build_native.py windows-x64` 或 `python -B scripts/build_native.py windows-arm64`。用 `where.exe link.exe` 确认首项位于 MSVC 工具目录。工作流通过 `vswhere.exe` 定位 `vcvarsall.bat`，在同一个 `cmd` 会话中初始化、检查链接器并构建，避免 Git Bash 选中 Git 自带的同名程序。

## 本机资源验收

[压测脚本](../scripts/soak_native.py)在临时目录编译[独立 C 宿主](../scripts/soak_host.c)，再通过正式入口加载指定的原生库。需 Python 3、C 编译器及 macOS 或 Linux。所有流量均在回环地址，测试进程临时启用入站并使用随机端口和独立任务库。脚本手动执行，不进入发布流程。

```sh
cargo build --release --locked -p download-kernel-native
lib=target/release/libdownload_kernel_native.dylib
python3 -B scripts/soak_native.py "$lib" --tasks 96 --rounds 60 > mixed.csv
python3 -B scripts/soak_native.py "$lib" --tasks 1024 --rounds 2 > tasks.csv
python3 -B scripts/soak_native.py "$lib" --tasks 12 --rounds 12 --piece-kib 16384 > pieces.csv
```

Linux 用同名 `.so`。每轮先创建、查询和移除指定数量的暂停任务，再同时保持 6 条 BT 下载、1 条 ED2K 和 1 条 HTTP 连接，核验文件、反向索取 BT 正文、暂停、继续、禁网和删除。最后检查任务、网络、窗口、控制额度和套接字回收。脚本只在测试进程模拟对端，原生库保持正式限额。

- **进程指标**由 C 宿主采集。RSS、峰值 RSS 以字节计，CPU 为进程累计毫秒，FD 包含标准输入输出和运行时句柄。macOS 另记物理占用、malloc 各区在用字节和块数。Linux 不可用的字段填 -1。
- **内核指标**来自 `/api/{clientId}/session`。进程与内核先后采样，`stopped` 行的内核计数取自停止前最后一次查询。暂停可保留空闲 BT 连接，禁网且清空任务后仅保留本机管理端口，停止后应无套接字。比较同一负载各轮清空后的趋势，分配器可能保留已经释放的空间。

## 存储诊断

Rust 默认向标准错误输出 `[storage]` 和单行 JSON，与 BT 调试开关独立。存储日志不随管理响应返回。宿主按 `code` 判断请求结果，通过任务状态和失败原因了解后台故障。

| 字段 | 含义 |
| --- | --- |
| `op`、`kind`、`code` | 操作、错误类别与系统原始错误码。`sqlite` 操作使用 SQLite 扩展码。没有底层错误码时为 null |
| `task`、`file` | 可用时提供任务序号和进程内文件代号。同一路径在一次运行中代号固定，不输出原始路径、下载地址、令牌或错误原文 |
| `offset`、`bytes` | 有读写范围时，记录文件内偏移和请求的字节数。实际已写入的进度以任务快照为准 |
| `fallback` | `true` 表示可选能力已降级。稀疏请求被拒绝或目录同步不受支持时继续。实际文件的创建、读写或同步失败时为 `false` |

Flutter 的 `[宿主存储]` 只记录宿主直接操作文件和目录时的错误。

**日志容量**　存储事件在 Rust 侧使用紧凑 JSON。以一次回归中的 28 条 `[storage]` 事件为样本，按 UTF-8 计入相同前缀和单个换行，保留全部字段后共 3,933 字节。相同事件改用空格分隔的 `key=value`（保留空值）为 3,263 字节。两者相差约 24 字节/条。此对比只衡量序列化格式，不包含回环 HTTP 封装或 Flutter 中文日志的时间戳与描述。BT 调试事件已有独立的文本格式。

## 下载诊断

原生接口不收集或转发 HTTP、BT、ED2K 诊断日志。Flutter 忽略旧版内核附带的诊断字段。任务变更通知、操作回执和错误码照常返回。

下列事件供直接使用 Rust 内核并显式绑定 `TransferLog` 的诊断工具参考。

### HTTP

| 事件 | 如何判断 |
| --- | --- |
| `dns_failed`、`address_rejected` | 区分解析失败和没有地址通过本机策略。 |
| `response` | 查看状态码、重定向次数、请求起点。elapsed_ms 是连接就绪后等待请求窗口、发送和接收响应头的耗时。 |
| `ranges`、`full`、`fallback` | resumed_bytes 是可复用的已同步字节总量。回退时检查是否缺少强 ETag、区间被拒绝或收到完整响应。 |
| `range_failed`、`http_retry`、`http_wait` | offset 和 end 表示本次请求的半开区间。retry_ms 是本次等待时长，server_ms 是服务端要求的等待时长。连接额度等本地等待不扣自动重试次数。 |
| `task_failed`、`manual_retry` | 本轮停止后可按任务编号检查手动重试，以及下一轮能否复用断点。 |

### ED2K

用 `generation` 关联共享登录、用 `source` 关联单次节点会话。两者只在本次运行中有效。

| 事件 | 如何判断 |
| --- | --- |
| `state` | 查阅任务阶段、是否配置 Server 和 Kad、直连来源数。Downloading 包含查源和等待 Peer 的时间。 |
| `login`、`server_failure`、`server_wait` | server 为从 0 开始的候选序号。结合 Low ID、错误原因和重试等待时间定位登录问题。 |
| `query`、`sources` | credit 是发送后剩余的查源额度。received 为回复条目数，candidates 为协议处理后的候选数，任务仍需审核地址及回连条件。 |
| `query_timeout`、`query_rejected` | 超过 30 秒未收到有效回复，或服务器明确拒绝查询。空列表单独记为 sources。常规重询间隔为 800 秒。 |
| `queue`、`accepted` | rank=None 表示还没有明确名次。retry_s 是下一次询问排位的等待秒数，不能据此预测何时获得许可。 |
| `interrupted`、`resume`、`verify_failed` | 对照分片编号、在途请求数、接力字节数及校验结果，确认中断后继承了哪些进度。 |

### BT

| 事件 | 如何判断 |
| --- | --- |
| `tracker`、`dht` | Tracker 记录站点编号、版本、事件、状态、接纳数及耗时，略过成功的停止通告。Empty 表示列表为空，Filtered 表示筛选后没有可用地址。DHT 记录响应和发布数量。 |
| `peer_connected`、`bt_error` | 握手通过后记录方向、模式、是否 µTP、是否请求元数据和版本。失败记录脱敏错误类别，跳过本地取消、额度不足和冷却等待。 |
| `metadata`、`layout`、`peer_verified` | 磁链元数据已校验、布局已绑定、托管连接首次交付有效分片。直接添加种子时可跳过磁链阶段。 |
| `piece_timeout`、`verify_failed` | 检查片号、在途数及校验失败后的重下策略。 |

## BT 详细调试

在启动宿主进程前设置环境变量 `DOWNLOAD_KERNEL_BT_LOG=1` 即可把诊断写到标准错误。默认关闭，首次使用时读取一次。调试结束后移除该变量并重启宿主。日志包含相对时间、任务序号和阶段统计，省略原始链接、名称、路径、哈希、访问参数和远端地址。

| 事件 | 如何判断 |
| --- | --- |
| `magnet.parsed`、`magnet.trackers` | `tr` 是输入条数，`repaired` 是处理过粘贴转义的条数，`missing_port` 是缺端口的 UDP 提示数。`retained` 是去重、校验和截断后的数量。`excess` 表示超过 512 个上限后跳过的提示数。IPv6 数量是各协议中的子集 |
| `tracker.session`、`tracker.request`、`tracker.result`、`tracker.accepted` | 实际通告受访问策略和拨号额度限制。`tier` 从 1 开始。按稳定的 `index` 关联结果，记录通过本机策略的候选数及下次查询等待时间。公开磁链收到候选后仍继续轮询其它到期站点，已通告站点遵守重询间隔 |
| `metadata.handshake`、`metadata.verified` | 元数据连接握手后还要接收内容并核对完整标识。 |
| `peer.connected`、`peer.closed` | 正文连接握手及退出时对端是否仍阻塞请求。 |
| `layout.bound`、`peer.verified`、`task.state`、`task.exit` | 文件授权、托管连接首次交付已验证整片、任务状态变化和退出。实际进度查看 `tasks/detail` 的 `view.task.written` 和 `view.task.verified`。 |
| `traffic.final` | 引擎正常退出时，在收尾流程之后记录下表中的 BT 累计字节，包含实际发生的停止通告 |

仅对 `tr` 的粘贴文本还原 `http\://`、`https\://`、`udp\://` 及其主机部分的 `\.` 和 `]\:`。访问参数沿用原有百分号解码规则。UDP 未指定端口时跳过该提示。按字段规范化的磁链用于计算任务指纹，`dn` 用于显示，也可作为多根目录的包装名。

## 最小接入

- macOS 联调时将试用进程的 `DW_LIB_PATH` 指向 `download-kernel-macos-universal.dylib` 的绝对路径。使用默认库名的宿主需要更新加载路径。
- iOS 试用构建只链接一份静态库。在试用目标的链接配置中，把原来的 `-force_load` 路径改为真机的 `download-kernel-ios-arm64.a` 或模拟器的 `download-kernel-ios-simulator-universal.a`。保留 `-u` 指定的两个启动和停止符号。两代静态库同时链接会出现同名符号。

Flutter 试用入口复用项目已有的 `EngineHost` 和 `EngineHttp`，按下例构造启动配置。未知或重复字段会使启动返回 `-3`，包括旧设置页的 `seed_ratio_limit` 和 `proxy`。失败时不会切换当前端口或令牌。旧管理路径（如 `/heartbeat`）返回业务错误码 5。下例中 `documents` 是当前客户端独占的、已存在的应用私有目录。

```dart
final host = EngineHost();
final http = await host.start({
  'client_id': 'kernel-trial',
  'document_path': documents.path,
  'max_concurrent_downloads': 8,
  'max_retries': 3,
});
try {
  final session = await http.read('v1/session', null, (v) => v as JsonObject);
  final tasks = await http.read('v1/tasks/list', {}, (v) => v as List);
  // 例子中仅查询。页面使用时由服务持有 http 和 host，退出时再关闭。
} finally {
  http.close();
  host.stop();
}
```

初始化需要 client_id 和 document_path。配置不一致时先停止已有实例。

| 选项 | 语义 |
|---|---|
| `max_concurrent_downloads`、`max_retries` | 默认 20 个下载名额、HTTP 重试 0 次。下载名额取 1–256 |
| `bt_port`、`bt_bootstrap` | BT 任务须提供宿主对外通告端口。可提供 DHT 引导 IPv4 地址数组。私有种子只允许 Tracker 发现 |
| `ed2k_port`、`ed2k_servers`、`kad_bootstrap`、`ed2k_peers` | ED2K 任务须提供通告端口。按需显式提供服务器、Kad 和直连来源的 IPv4 地址数组。该配置对本次启动的所有 ED2K 任务生效 |
| `bt_inbound`、`ed2k_inbound` | 两个布尔开关均默认关闭。开启时对应的通告端口必须为 1024–65535，同时开启时端口必须不同。修改后重启内核生效 |
| `loopback_only` | 默认关闭。打开后仅允许回环测试来源，适合本机验收 |

地址使用 `IP:端口`，每类最多 64 个。BT 下载和磁链解析优先使用 TCP，连接被拒绝、超时或不可达时按剩余时限尝试一次 µTP。握手内容不匹配、正文校验错误和策略拒绝不会触发回退。关闭入站时仍可在出站连接上双向传输。内核不内置公网节点清单。网络策略通过 `POST /api/{clientId}/online` 下发。禁止把旧版 `seed_ratio_limit` 作为默认策略发送。BT 和 ED2K 新任务默认无限分享。宿主应在网络不可用或蜂窝策略禁止时关闭在线状态。

启用入站时，ED2K 在相应端口绑定 IPv4 TCP，BT 在同一通告端口号独立绑定 IPv4 TCP、IPv4 UDP 和 IPv6 UDP（µTP）。IPv6 UDP 只接收 IPv6。默认按地址族绑定 `0.0.0.0` 和 `::`，仅接收符合公网地址策略的来源。测试模式 `loopback_only` 只绑定 `127.0.0.1` 和 `::1`。监听共用 32 个入站名额，启用 ED2K 时为回调预留 2 个。BT 只分派公开任务。ED2K 处理普通文件请求和本轮下载回连，不自动分派缺少文件标识的上传邀请。离线时保留 TCP 监听，拒绝新会话，关闭 µTP 端口。重新上线或切换网络时重新绑定 UDP。通告端口冲突时允许出站 µTP 回退到临时端口，该端口不接收入站。退出内核释放端口。没有自动路由器映射。

## 管理协议

原生宿主按 [C 头文件](../include/download.h) 的无参接口启动，取得端口后通过 HTTP 初始化。

管理请求正文最多 4 MiB，超出返回 HTTP 413。添加时一次提交任务参数。响应丢失可通过[任务变更](#任务变更与界面同步)核对结果。Rust 按实例恢复任务，不提供由 Flutter 逐条或批量回填来源的接口。

业务请求和回复使用 Protobuf。表中对象仅用于说明参数结构。Reply.code 为 0 时读取 data，非零时读取 message。

| 方法与路径 | 请求与返回 |
|---|---|
| GET `/api/{clientId}/session` | `kernel` 含发布版本 `version`、接口版本 `api_version`、构建提交号 `build`（缺失时为 null）。另有在线状态、暂停范围、名额、网络和窗口用量。`inbound.bt`（TCP）、`inbound.bt_utp`（UDP）和 `inbound.ed2k`（TCP）分别返回 `disabled`、`listening` 或 `unavailable`。已注册的端口离线时返回 `waiting`，µTP 在 BT 暂停时也返回 `waiting`。任一地址族在通告端口接收入站时 `bt_utp` 即为 `listening`。端口绑定失败只影响对应的入站路径。监听成功仅表示本地已绑定 |
| GET `/api/{clientId}/tasks` | 返回 `task_id`、`view`、`state`，按创建顺序批量读取三协议的快照与驱动状态。失败时含 `failure_kind`，有 HTTP 响应码时另含 `http_status`。进度和分享状态见 `view.task`，输出访问受阻见 `view.recovery_blocked` |
| POST `/api/{clientId}/tasks/list` | `{}`。初次展示或重建列表时读取。可选 `task_ids` 只查询指定任务。包含任务快照及 `display`，不展开连接和 BT 文件数组 |
| GET `/api/{clientId}/ws` | WebSocket 二进制 Event，包含设备 ID 和事件类型 |
| POST `/api/{clientId}/tasks/changes` | 收到事件后按游标读取变化。无游标发 `{}`，有游标发 `{"cursor":"上次返回值"}`。返回 `cursor`、`reset`、去重后的 `task_ids`、增量列表摘要 `summaries`（仅在 `reset=false` 时返回）、删除标识 `removed` |
| POST `/api/{clientId}/tasks/inspect` | `{"task_id":[1,2]}`。返回任务状态和 `display`，已绑定的 BT 任务带文件映射。展示用 `metrics` 只含 `completed_at_ms` 和按时间排列的下载速率数组 `download_history`（字节/秒）。任务不存在时成功返回 `null`。 |
| POST `/api/{clientId}/tasks/add` | 普通链接提交 `{"link":"https://example.org/a","directory":"/absolute/dir"}`。结构化入口改传 `{"source":{…}}`。返回 `task_id`，HTTP 和 ED2K 另有实际路径 `output`，导入种子另有 `outputs` 及 `layout_revision` |
| POST `/api/{clientId}/tasks/lookup` | 可选的结构化查询，只接受 `{"source":{…}}`。HTTP 和 ED2K 使用请求的输出路径，导入种子使用 `request`，磁链使用 URI 和保存目录。命中返回当前回执，未命中返回 `null`。查询不创建任务、不改变暂停意图 |
| POST `/api/{clientId}/tasks/owned` | `{"paths":["/absolute/path"]}`。每批 1–256 条已存在的绝对路径，按序返回是否为登记输出或其祖先目录。包含保留的未选输出和旧布局登记的整片文件。新布局的内部片缓存不属于用户输出。无法确认时宿主应取消文件删除 |
| POST `/api/{clientId}/bt/preview` | Request.torrent 传原件，返回 fingerprint 和文件列表。添加时再次携带原件 |
| POST `/api/{clientId}/bt/layout` | `{"task_id":[1,2],"uri":"magnet:…","directory":"/absolute/dir"}`。核对原磁链和目录后查询或接续绑定。未就绪返回 `null`，已绑定返回 `files`、`outputs` 和 `layout_revision`。正常添加和恢复均由 Rust 主动安排绑定 |
| POST `/api/{clientId}/bt/selection` | `{"task_id":[1,2]}`。返回任务号、`layout_revision`、版本和隐私标志、`files`。文件含原始 `file_id`、相对路径分段 `path`、长度 `length` 和 `selected`。未选项仍在清单，填充项跳过。等待布局时成功返回 `null` |
| POST `/api/{clientId}/bt/selection/update` | `{"task_id":[1,2],"expected":[1,3],"selected":[0,2]}`。携带刚读取的布局版本和完整的原始文件编号集合。空集合、重复、越界或填充编号无效。旧版本返回 `Stale`。成功返回 `null`，发生修改后通过任务事件刷新详情 |
| POST `/api/{clientId}/bt/outputs` | `{"task_id":[1,2]}`。只读当前清单，返回 `task_id`、`layout_revision` 和非填充文件的 `outputs`。未选文件保留空位 |
| POST `/api/{clientId}/tasks/detail` | `{"task_id":[1,2]}`。返回原始状态、连接明细 `connections`、跨启动统计 `metrics` 和本次运行的 `session_body.download`。HTTP 另含 `pieces`，无可恢复分片时为空数组。每片的 `start`、`end`、`written`、`next` 均为绝对字节位置，区间不含 `end`。实时进度用 `(written - start) / (end - start)`，完成用 `next == end`。BT 和 ED2K 另含 `session_body.upload`。不含 `display`，任务不存在时成功返回 `null` |
| POST `/api/{clientId}/bt/trackers/update` | `{"task_id":[1,2],"urls":["https://example.org/announce"],"announce_after_complete":false}`。地址和开关可分别更新。返回 `added`、`duplicated`、`invalid`、`blocked`、`exceeded`、`total` 和当前开关。私有任务禁止外加站点 |
| POST `/api/{clientId}/tasks/retry-http` | `{"task_id":[1,2]}`。重试已经失败的 HTTP 任务 |
| POST `/api/{clientId}/commands` | `{"command":{"Pause":{"Task":[1,2]}}}`。一次请求等待操作结束。成功时 `data` 含 `operation_id` 与最终 `phase`，失败时 `code` 非零 |
| POST `/api/{clientId}/operations` | `{"operation_id":[1,3]}`。仅在本次运行中按操作号诊断。记录过期或服务重启后返回 `UnknownOperation` |
| POST `/api/{clientId}/config/get` | `{"key":"theme"}`。返回 `{"found":true,"value":"dark"}`。键不存在时 `found=false`，`value=null` |
| POST `/api/{clientId}/config/set` | `{"key":"theme","value":"dark"}`。写入或覆盖当前数据库的应用配置，值可为任意 JSON，包括 `null` |
| POST `/api/{clientId}/config/delete` | `{"key":"theme"}`。删除应用键。键不存在也成功 |
| POST `/api/{clientId}/limits` | `{"scope":{"Direction":"Download"}}`。查限速版本、当前限制、流量和等待者 |
| POST `/api/{clientId}/traffic` | `{"task_id":[1,2],"direction":"Download"}`。查任务经过的各层限制 |
| POST `/api/{clientId}/online`、`/api/{clientId}/network-changed` | 前者提交 `{"online":false}` 停止外部传输并暂停入站服务，后者提交 `{}` 使旧路径失效 |

[应用配置](src/api/config.rs)的键为非空字符串，写入或删除成功时 `data=null`。应用键与内核配置分开存放。保存同名键不会修改内核并发数、暂停状态或限速。设置这些参数仍使用管理命令。读取时依据 `found` 区分“已存入空值”和“没有此键”。

### 任务添加

普通 HTTP(S)、公开磁链、ED2K 共用 `link` 和已授权的绝对目录 `directory`。Rust [解析链接](../src/link.rs)，识别整条链接的外层百分号编码，并按协议解释内部字段。保留 HTTP 查询结构，`?q=%26x` 和 `?q=&x` 属于不同请求。等价编码的同一链接在同一目录复用原任务。HTTP 和 ED2K 的不同地址即使内容相同也独立建档。BT 还按[完整 InfoHash](src/api/tasks/duplicate.rs)查重。重名时按[顶层命名规则](../docs/task-output-paths.md)编号。

```json
{
  "link": "https://example.org/中文 文件.iso",
  "directory": "/absolute/downloads",
  "paused": false
}
```

结构化来源使用 `source`，与 `link`、`directory` 顶层字段互斥。例如 HTTP 可传 `{"source":{"kind":"http","url":"https://example.org/a","output":"/absolute/dir/a"}}`。导入种子的做法见[BT 与 ED2K](#bt-与-ed2k)。

- `paused` 默认 `false`。BT 和 ED2K 的 `share_ratio` 为 0 时不限倍率，正整数指定目标倍率。HTTP 忽略此项。
- `announce_after_complete` 仅适用于 BT。公开磁链允许通过 `trackers` 追加地址，最多提交 4096 项，实际保留仍受站点去重、校验和数量限制。其他来源忽略该数组。
- [任务输入](src/api/tasks/input.rs)及初始分享策略随任务持久化。命中已有实例时返回原任务号，导入种子时覆盖选片，保留暂停、进度、实际路径和退避。已进入删除流程的实例不能更新。
- 重复添加时只合并本次明确提交的设置。BT 和 ED2K 可更新 `share_ratio`，BT 可更新 `announce_after_complete`。省略的字段保持原值。调整倍率不会解除手动停传。
- 对同一公开磁链，追加站点使用顶层 `trackers`。Rust 逐项校验、去重并[增量保存](../src/runtime/bittorrent/mod.rs)，离线或暂停时也能保存，不会因此拨号。省略或传空数组都不会清空已有站点。同一内容的不同链接仍需经过 BT 查重。按任务号操作时也可调用 `/api/{clientId}/bt/trackers/update`。

### 任务变更与界面同步

每个 Flutter 会话建立一条 WebSocket 连接，接收本机和远端的变化提示。

| 收到的信号 | 客户端动作 |
| --- | --- |
| `READY` | 建立订阅后立即同步。首次可复用配置策略时取得的游标，断线重连后重建完整快照 |
| `CHANGED` | 携带最近一次同步成功的游标读取变化。同步期间再次收到信号时，完成当前批次后补读一次 |
| 连接断开或同步失败 | 保留列表，退避后重新连接并读取完整快照 |

同步按以下顺序进行。

1. 先调用 `POST /api/{clientId}/tasks/changes`。无游标、服务重启或游标过期会返回 `reset=true`。此时用 `POST /api/{clientId}/tasks/list` 读取完整列表。先取游标再读列表可覆盖两次请求之间的变化。
2. 若 `reset=false`，将 `summaries` 按实例号合入列表，按 `removed` 删除。两者必须完整覆盖本轮 `task_ids`。增量不携带链接或路径。新增或布局版本变化的任务通过 `tasks/list` 传入 `task_ids` 批量补取展示字段。首次打开详情时调用 `POST /api/{clientId}/tasks/inspect`，后续只有当前详情的实例号出现在变更中才再次调用。旧服务未提供 `summaries` 时仍可按标识逐项查询。
3. 整批读取与解析成功后再替换视图并推进内存游标。每个观察者独立维护游标，服务最多保留 4096 条进程内变更记录，单批按任务号去重。

[管理层](src/api/changes.rs)收到添加、暂停、继续或删除等管理操作的变更通知时立即唤醒订阅者。驱动、连接、写入和流量变化首次合并 100 毫秒，持续变化时约每 500 毫秒推送一次，最后一次变化也会送达。单纯的做种计时增长不产生任务差异，读取游标也不会再次触发推送。

连接变化和正文结算可以独立触发对应任务的详情更新，即使写入量没有改变也会通知。共享套接字流量不再触发任务事件。单独发生这些变化时，内核按实例号记录变更，不遍历任务列表。



[`display`](src/api/tasks/display.rs) 中 `created` 为 Unix 毫秒，`path` 为保存父目录，`name` 为顶层名称，`directory` 标识顶层是否为目录。链接任务可带 `link`，种子导入可带 `key`。这些数据仅供已鉴权的管理端展示，禁止写入诊断日志。

BT 绑定后，`inspect` 的 `display.outputs`、`file_ids`、`lengths` 和 `verified_bytes` 逐项对应。未选文件的输出和已校验字节数都为 `null`，选中但尚无已校验分片的文件为 0。跨文件片只给每个已选文件累计该片覆盖的实际内容，填充区不占数组位置。改选、恢复和缺失文件重检时随断点一起重算，查询无需扫描分片或读取下载文件。

### 任务状态与计量

会话的 `kernel.task_states` 为 true 表示每项均有驱动状态。`GET /api/{clientId}/tasks` 提供轻量状态，Flutter 使用带展示信息的 `list` 和 `inspect`。列表使用同一批控制器快照，驱动状态在随后一次调度循环中采集，二者可能短暂处于不同阶段。

- `Offline`、`Blocked`、`Waiting` 分别表示离线、等待资源和等待重试。HTTP 的 `Waiting` 可能带上次请求的错误分类和状态码，任务会继续重试。只有 `Failed` 表示驱动本轮已终止，P2P 下载完成后也可能是分享失败。
- `AwaitingSource` 是底层驱动等待 Rust 恢复输入的内部状态。展示接口按任务意图映射为 `Queued`、`Paused` 或 `Completed`。输入不可用时可见 `Failed` 和 `failure_kind=source`。`Resolving` 等待元数据，`AwaitingLayout` 等待 Rust 绑定输出。暂停、删除和恢复受阻优先于布局分配。
- 下载目录临时离线或权限不足时，恢复目录后可对该任务点“继续”。内核等到下次获准调度才查文件。链接替换、元数据损坏等异常仍保留隔离。
- `view.task.written` 为用户所选内容去重写入量，`verified` 和 `recoverable` 包含从数据库恢复的已验证量和断点量，数值不代表本次启动已读盘复核。正文流量读取 `/api/{clientId}/traffic` 的同一任务层 `usage.transferred`，单位为字节，计入重试，内核重启清零。上传累计量 `view.task.uploaded` 可跨重启保留。连接和控制报文单独统计。

列表和详情的 `view.download_rate`、`view.upload_rate` 为当前正文速率，单位为字节每秒。页面查询暂停或已完成任务时跳过协议驱动，速率为零。完成时间由任务记录 `view.task.completed_at_ms` 提供，未知时为空。展示接口在 `metrics.completed_at_ms` 保留兼容值。

管理详情的 `metrics.speed_history` 最多记录 100 个下载速率变化点，包含 Unix 毫秒 `at_ms` 和字节每秒 `download`。缺失或损坏时返回空数组。数据库版本 11 将旧完成时间迁入任务记录。续传只使用已提交的任务状态和断点。管理接口不再返回历史峰值、统计时长或重复的累计流量字段。

### BT 正文和连接周期

任务详情中的 `session_body` 使用正文限速器的结算量。界面进度使用 `view.task.written`，校验量使用 `view.task.verified`。任务级限速查询仍可读取 `/api/{clientId}/traffic`。

- Tracker 按事件和间隔重新通告。HTTP(S) 每次建立连接，UDP 每次使用独立套接字，连接 ID 仅在当次交换中使用，60 秒后失效。常规间隔取服务端 interval，HTTP(S) 还取 min interval 的较大值，限制在 60 秒到 7 天。同一站点和寻址版本连续失败时，每次增加 30 秒，最长 30 分钟。原生配置对解析和每个地址的交换分别给 12 秒，通常先于 UDP 首次 15 秒重传计时到期。主动退出留给停止通告的总时间为 1 秒，不能保证送达。
- DHT 查找和 ED2K Server 登录分别按连续失败次数计时，每次增加 15 秒，最长 5 分钟。DHT 查找成功后清零，ED2K Server 在线满 1 分钟后清零。网络层对超时或不可达的路径固定冷却 3 秒。
- BT Peer 通常先拨 TCP，建连被拒、超时或不可达时才在剩余时限内尝试 µTP。新拨号和握手受 180 秒的会话期限及网络层更短的尝试期限约束。托管正文连接按实际进展回收，收到保活帧不能延长空闲期限。当前没有定时发送 BT 心跳。µTP 的确认、重传和零窗口探测由传输层处理。

### API 7 的诊断变更

- 移除 `bt/peers` 和 `bt/trackers` 两个明细查询。追加地址和设置完成后通告仍调用 `bt/trackers/update`，直接使用操作回执。详情不再缓存和返回 `tracker_update`。
- `session` 和 `tasks/changes` 不再提供 `bt_traffic`。连接明细、会话流量和 BT 通告设置通过 `tasks/detail` 查询。
- 需要排查 BT 连接时，参见「BT 详细调试」。Flutter 日志不包含节点事件。
- 读取旧快照时兼容 `requests` 和 `attempted`，忽略旧的展示字段。首次保存会按新的字段集写回。旧内核可能无法恢复精简后的快照，部署时应配套升级。
- 分析连接时应区分重复连接、取消和未结束的请求。握手成功不能证明数据有效。

### 用户命令

向 `POST /api/{clientId}/commands` 提交一次，Rust [等待操作完成](src/api/commands.rs)后返回。在暂停和删除时，这包括排空相应资源和持久化。在继续时，入队即算完成，获取元数据、连接远端和传输正文由调度器继续处理。成功响应示例如下。

```json
{"code":0,"msg":"","data":{"operation_id":[1,3],"phase":{"Finished":{"Ok":"Applied"}}}}
```

失败时检查非零 `code` 和 `error`。界面根据 WebSocket 通知同步任务状态。若传输超时，不能据此判断命令未执行，也不要自动重发。同一次运行中可用 `/api/{clientId}/operations` 查看已有操作号，或附相同 `operation_id` 和原命令核对原结果，不重复执行副作用。以下各项为 `command` 字段值，ID 仅作示例。

| 操作 | 值 |
|---|---|
| 暂停、恢复 | `{"Pause":"All"}`、`{"Resume":{"Protocol":"Bt"}}`、`{"Resume":{"Task":[1,2]}}` |
| 删除 | `{"Remove":[1,2]}` 保留用户下载文件。`{"Purge":[1,2]}` 还尝试删除登记的普通文件，包括已取消勾选且仍归本任务管理的输出 |
| BT 改选文件 | `{"SelectBt":{"task":[1,2],"expected":[1,3],"outputs":[null,"/absolute/b"]}}`。`expected` 必须取自该任务当前 `view.layout_revision`。按预览顺序给出完整映射，版本过期返回 `Stale`，选择未变则不排空连接、不更新版本。不能直接修改仍选中的文件路径。Flutter 使用 `bt/selection/update`，由内核生成完整映射并执行同一命令 |
| 全局分享许可 | `{"GlobalSharing":false}` 关闭全部任务上传，等待在途上传退出并保存上传量和服务时间。会话 `sharing_enabled` 反映开关。新任务继承，重启保留，下载独立运行 |
| 单任务分享 | `{"Sharing":[[1,2],false]}`、`{"Policy":[[1,2],{"Ratio":3}]}`、`{"Policy":[[1,2],"Unlimited"]}` |
| 并发、优先级 | `{"SetSlots":{"downloads":8,"uploads":4}}`、`{"Priority":[[1,2],10]}` |
| 共享下行限速 | `{"SetLimit":{"scope":{"Direction":"Download"},"expected":null,"limit":{"Rate":{"bytes_per_second":1048576,"burst":65536}}}}`。再次修改需传 `saved.revision`，取消上限使用 `"Unlimited"` |

两种删除都先停止该实例的工作，等待连接、在途读写和相关许可释放，再清理该实例的新布局交界片缓存。内部缓存路径或清理失败可能使操作报错。仅 `Purge` 对用户输出执行清理。Rust 将[任务独占根登记](../src/storage/directories.rs)和当前受管清单交叉核对，按目录合并同步，从最深层向上清理。旧布局的单体整片文件仍按登记输出处理。公共保存目录始终保留。

每个文件删除前都会再次检查登记路径。同路径换入的普通文件也可能被删除。链接、被换成目录的文件和无法访问的文件仅记录脱敏存储日志，继续处理其他路径。只尝试删除本任务创建且仍为空的目录，其他任务、用户文件或新放入的条目会阻止所在目录被删除。

两种操作完成后都会清理实例、来源关联、任务级限速和恢复数据，保留已提交的 BT 交换元数据和导入的种子原件。进程中断可能发生在文件处理和数据库提交之间，重启不会接续删除命令。按变更通知重读详情，只有查询成功且实例已不存在才移除列表项。

`Sharing` 只改当前实例的 `manual_stop`。`GlobalSharing` 不覆盖该标记。两者都允许时仍需满足暂停、倍率、授权和网络条件。手动停止、达到目标和暂停可以分别保留，恢复跟随全局不会恢复已暂停的下载。

### BT 与 ED2K

[BT 查重](src/api/tasks/duplicate.rs)先核对原请求，再以选定的完整 InfoHash 查重。混合种子及双摘要磁链优先使用 SHA-1，仅含 btmh 的磁链保留 SHA-256。已建立清单的同目录任务沿用旧实例和进度，导入种子时按最后一次有效提交更新选择。公开磁链不能替换私有种子。以下情况会换实例。

- 同一内容改到其他目录。保留旧输出和内部片缓存，新任务按元数据复核可复用的交界片。普通片和旧进度不会直接复制。
- 导入种子补齐尚无文件清单的磁链。即使目录相同，也先退出旧实例，再按种子和本次选择建档。

旧实例移除和新实例建档分别提交。若新建失败，需查询最新列表确认状态，不能依靠旧回执恢复。

- ED2K 的 `source` 使用 `{"kind":"ed2k","link":"ed2k://…","output":"/absolute/file"}`。来源提示不直接授予访问权限。
- 本地种子先调用 `/api/{clientId}/bt/preview`。Rust 从同一份字节计算整文件 SHA-256 和预览，单份最多 16 MiB。每个服务只保留最近一次成功预览，预览本身不写任务库。确认时向 `/api/{clientId}/tasks/add` 提交 `source`，包含 `kind=imported_torrent`、`request`、`fingerprint`、`directory`、`name` 和 `selected`。后者使用预览中的原始 `file_id`，过滤填充后编号可能不连续。Flutter 用来源路径摘要、文件指纹和规范保存目录生成稳定的请求摘要 `request`。创建回执丢失可通过变更通知确认结果，或使用同一结构化来源查询 `lookup`，无需重读原件。`outputs` 按预览顺序返回，未选位置为 `null`。
- 新任务按完整文件树确定顶层。单个根文件直接保存，统一根目录沿用，多根才加包装目录。出现重名只改顶层，如 `a.tar（1）.gz`、`目录（1）`。HTTP 和 ED2K 单文件沿用同一编号方式。跨文件 Piece 在[内部缓存](../docs/bt-parts.md)中按片号单独存放，宿主无需创建或提交它。
- 公开磁链也可传结构化 `source`，例如 `{"kind":"public_magnet","uri":"magnet:…","directory":"/absolute/directory"}`。添加时即授权目录。Rust 按 InfoHash 先查已提交的交换元数据，未命中时从 Peer 获取并验证。后台绑定使用 `so` 作为初选，下载不依赖界面刷新。私有元数据禁止用于公开发现。
- `x.pe` 是公开磁链的直连候选，接受 IP 与端口，去重后最多 64 个。须满足宿主配置的全部 Peer 地址策略，沿用连接额度和退避。候选本身不代表连通或已取得资源。
- 数据库对同一组完整 InfoHash 只保留首份交换数据（原始 `info` 和必要的 `piece layers`）。种子的外层 Tracker 随导入实例保存。同哈希新任务不继承旧任务的 Tracker、Peer、选片和进度。
- 添加 BT 任务时可在顶层传 `announce_after_complete`，新任务默认 `true`，重复添加时省略则维持原值。详情接口返回相同字段，未恢复来源时为 `null`。关闭后，已开始的会话在整种完成时通告 completed，再尽力发送 stopped。部分文件完成跳过 completed。此开关不关闭 Peer 分享或 DHT。
- 启动配置可传 `start_offline: true`，允许宿主先下发网络和分享策略。Flutter 本机宿主采用此模式。启动只恢复未完成的下载任务。已完成任务只保留列表摘要和去重索引，首次联网、切换全局分享和同步分享倍率都不会自动恢复做种。
- `POST /api/{clientId}/online` 可同时传 `network_disabled` 和 `mobile_restricted`。主动禁网持续到显式传 `network_disabled: false`。仅传 `online: true` 无法解除主动禁网。`GET /api/{clientId}/session` 返回 `network_disabled` 和 `offline_reason`，后者为 `user_disabled`、`mobile_data_restricted`、`no_network` 或在线时的 null。离线保留任务暂停状态和本地管理接口，网络名额 5 秒内未归还时返回 Draining。
- BT 每个任务按 IP 和端口去重，内部使用稳定的 PeerId 调度。Piece、元数据和 PEX 快照引用失效编号时直接跳过。同一地址只启动一个会话。Peer 恢复数据只保存地址。公开任务重启或继续时，按当前策略重新检查历史 Peer 并加入首轮调度，无需等待 Tracker 回包。当前 Tracker 列表与恢复数据中的站点按完整 URL 去重，首轮重新通告。暂停后清空超时次数、成功耗时与下次调度时间。连接状态为未连接、连接中、已连接空闲和运行中。握手后按任务内实际 Peer ID 去重。Tracker 返回的 ID 不限制普通握手。
- 任务候选上限为 512。满池收到新地址时，只有未连接、未在拨号且连接超时超过 5 次的节点可以被替换。先选连接超时次数最多的，再选下次调度时间最晚的。没有合适节点时忽略新地址。请求超时不参与淘汰。
- 每个 Peer 同时只领取一个 Block，多个 Peer 可以协作下载同一个 Piece。连接和请求分别统计连续超时次数，各自成功后清零。建连预算依次为 2、3、5、8、12 秒。没有成功样本时，Block 响应预算为 6、10、15、30、60 秒，正文累计读取预算为 10、15、30、45、90 秒。有成功样本时按最近一次耗时调整。超时后释放领取权和窗口，前五次分别等待 10、20、30、40、40 秒，第六次等待 50 秒，此后每次增加 10 秒，最多 600 秒。无法恢复帧边界时断开连接。
- 对端异常按建连和请求阶段分别递增。连接重置、意外断开、元数据拒绝和普通请求拒绝从 10 秒开始，连接拒绝和不可达从 30 秒开始，协议错误从 300 秒开始，元数据大小异常为 600 秒。同一阶段后续异常取上次延迟加 10 秒与本次起始值中的较大者，最多 600 秒。对应阶段成功后重置。异常不会累计到超时次数。校验失败和元数据大小冲突保留独立的归因处理。
- 每个任务最多 30 条 Peer 连接。连接满额且有可立即拨号的候选时，先回收空闲的非 Choke 连接，再考虑空闲的 Choke 连接。同组优先回收最久没有派发任务的连接，建立连接或领取任务后保护 10 秒。
- `GET /api/{clientId}/session` 的 `network.sources` 统计已占用的来源名额。内建 BT 出站连接在同一任务、同一寻址版本、同一端点下共用一个候选名额。TCP 和直接 µTP 各自保留路径授权和失败记录，路径总数受 `routes` 限制。物理连接、并发拨号、同 IP 和带宽限额仍分别执行。
- 公开 BT 任务使用 Tracker、已配置的 DHT、磁链显式地址和 PEX 发现节点。确认元数据公开后，在已有连接上协商 ut_pex。任务共享上轮快照，连接变化后每 60 秒最多发起一轮增量通告。新连接不补发历史快照。接收时只处理 added 和 added6，忽略 dropped 和 dropped6。推荐者断开不会撤销已入池的地址或中断拨号。重复推荐保留原有退避时间。原生 App 不启用 BEP 55 协调打洞。TCP 和直接 µTP 仍可使用。私有任务只通过 Tracker 发现节点。
- 暂停 BT 任务会停止该任务的 Tracker、DHT 查询和新拨号，取消在途请求，释放正文窗口和选片权。
- BT 位图按片数校验帧长和尾部填充。位图较大时分段竞争控制字节令牌，整帧只计一次控制消息。控制预算按许可计费。其他控制消息的单帧限制不变。
- 原生 BT 连接连续 180 秒没有正文收发进展时回收，暂停和继续分别重新计时。保活帧不延长时限。对端关闭、删除任务或禁网会提前释放连接，名额紧张时优先回收符合限制的暂停连接。继续时复用仍然可用的连接，其余按调度策略重连。
- 公开磁链按时间顺序调度。首轮 Tracker 每任务最多 20 个在途请求，站点均已检查后最多 1 个。Hybrid 两个版本共享额度，仍受总拨号和同 IP 等限制。增量更新不会重置已有地址的冷却时间。原始 announce-list 保持分层，私有任务只用一个活动站点。恢复记录按站点保存完整 URL，请保护其中的访问参数。公开任务还有到期站点排队时，首次通告的 DNS 与全部 IP 共用一次尝试时限。变更的调度数据约每 30 秒批量保存，暂停和正常退出时刷新。
- `state` 取值区分 `unchecked` 未检测、`blocked` 策略禁止、`timeout` 超时、`unreachable` 解析或连接失败、`rejected` 拒绝、`invalid_response` 回包无效、`empty` 正常响应但无节点、`filtered` 全部候选被过滤和 `available` 有可用候选。候选仍需实际拨号和握手。暂停、取消和本地额度耗尽不会将站点记为不可达。
- [调度时](../src/controller/worker/prepare.rs)检查登记输出。普通文件存在时沿用断点。缺失时撤销无法恢复的片，按原路径补建文件。已提交的 BT 交界片若可从[内部缓存](../docs/bt-parts.md)复核通过，可补写到缺失的输出。BT 和 ED2K 的恢复片在首次上传读取时还要复核，失败不发送。
- `view.recovery_blocked=true` 表示无法安全访问该任务的输出。本轮禁止下载或分享，保留暂停意图和断点。目录暂时不可用时，检查挂载点和访问权限后可以点“继续”。路径替换等其他受阻原因需排查修复后重启内核。可用 `Remove` 移除任务并保留文件。任务库损坏或数据库 I/O 错误仍可能阻止启动。
- `Resume` 保留其他范围的暂停意图。单任务 `Resume` 或开启单任务分享时，Rust 按实例读取必要的来源和授权，尝试重建失败的协议驱动或继续磁链布局。HTTP 失败也可单独使用 `/api/{clientId}/tasks/retry-http`。

## 内核文件日志

宿主成功初始化后在文档目录的 `application/rust-logs/` 创建 `kernel-<启动或轮转时的Unix秒>-<序号>.log`。时间采用 UTC。每次启动、跨 UTC 日期或达到 5 MiB 时新建文件。新文件预留 5 MiB，总预算 20 MiB，保留最多 72 小时，启动、轮转及空闲期间清理。只处理该目录内符合命名规则的普通日志文件。

日志按任务序号和本次进程内的连接序号关联。记录任务状态、元数据、握手、首次收到正文、首次校验成功、连接结束、竞争回收、校验和存储错误。竞争回收查找同一 task 和 conn 的 `peer_evicted`，单独的 `Cancelled` 不能说明回收原因。Tracker 结果、Peer 失败与退避、请求超时、HTTP 响应及重试、ED2K 登录和查源异常逐条写入。相同事件不会按时间限频或合并。Peer 各下载阶段沿用协议层的首次事件，避免重复打印每个 Block。peer_retry 中的 timeouts 依次表示连接和请求的连续超时次数，peer 是当前任务内的十六进制 PeerId。pex_pool 记录每批收到、实际新增和当前池内的节点数，pex_dial 记录新 PEX 节点首次调度，PexConnected 记录握手成功。测试订阅与手动打开的命令行调试输出独立。

独立写线程使用 512 条的有界队列，通常每秒刷新。队列满、写入失败或进程异常退出时可能缺少日志。日志不参与状态恢复，也不会发送到 Flutter。
