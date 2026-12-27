# 新下载内核的 Flutter 联调包

启动、部署和联调见[网关说明](../docs/gateway.md)。使用配套的原生库和 Flutter 客户端。

**目录**　`document_path` 为当前客户端独占的应用文档目录。任务库位于 `application/db/tasks.sqlite3`，Flutter 日志位于 `application/logs/`。库中可能含链接和 Tracker 访问参数，须保护整个私有目录。用户下载文件写入获准目录，新的 BT 跨文件片写入私有的 `application/.parts/`。

**旧库处理**　[应用入口](../src/storage/trial.rs)初始化空库或重开当前 [v9 任务库](../src/storage/schema.sql)。本内核的 v7 和 v8 在[独占事务](../src/storage/database/migration.rs)中升级，保留已提交的任务、来源、托管进度和 BT 站点快照。旧非托管单文件保留路径，原独立断点不再使用。固定路径上的旧引擎 v1–v4 库必须通过版本、表和外键检查，才能在独占事务中替换旧表。旧任务不迁移。遇到未知结构、路径别名或无法独占的数据库时启动失败。其他位置的旧试用库、用户下载文件和种子原件保持原状。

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
- `BT_SAMPLE` 是运行中累计快照。用最后一条 `final=true` 核对收到、写入、校验和各阶段质量。`BT_STOP` 记录禁网后占用和流量。测试通过表示采样与清理正常，资源可用性看 `verified`，协调交付看 `quality.initiator.delivered`。收到 CONNECT 后依然可能被本机准入拒绝，只有发出 SYN 且建连已结算的尝试进入 `rates.punch`。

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

默认启用，与 BT 调试开关独立。Rust 向标准错误输出 `[storage]` 和单行 JSON。每个原生运行时还暂存最多 32 条去重后的事件，通过下一次本机管理响应附带可选数组 `storage_events`，取出后清空。后台故障也可能附在成功的 JSON 响应中。宿主只按 `code` 判断当前请求结果。SSE 仅发送变更信号，没有管理响应时可查标准错误。

| 字段 | 含义 |
| --- | --- |
| `op`、`kind`、`code` | 操作、错误类别与系统原始错误码。`sqlite` 操作使用 SQLite 扩展码。没有底层错误码时为 null |
| `task`、`file` | 可用时提供任务序号和进程内文件代号。同一路径在一次运行中代号固定，不输出原始路径、下载地址、令牌或错误原文 |
| `offset`、`bytes` | 有读写范围时，记录文件内偏移和请求的字节数。实际已写入的进度以任务快照为准 |
| `fallback` | `true` 表示可选能力已降级。稀疏请求被拒绝或目录同步不受支持时继续。实际文件的创建、读写或同步失败时为 `false` |

Flutter 将诊断写入 `application/logs/log_YYYY-MM-DD.txt`。检索 `[引擎存储]` 查看 Rust 存储事件，检索 `[宿主存储]` 查看宿主侧目录等文件操作错误。降级记为 WARN，真实存储错误记为 ERROR。若日志所在卷也无法写入，文件日志可能缺失。

**日志容量**　存储事件在 Rust 侧使用紧凑 JSON。以一次回归中的 28 条 `[storage]` 事件为样本，按 UTF-8 计入相同前缀和单个换行，保留全部字段后共 3,933 字节。相同事件改用空格分隔的 `key=value`（保留空值）为 3,263 字节。两者相差约 24 字节/条。此对比只衡量序列化格式，不包含回环 HTTP 封装或 Flutter 中文日志的时间戳与描述。BT 调试事件已有独立的文本格式。

## 下载诊断

Flutter 在 `application/logs/log_YYYY-MM-DD.txt` 中按 `[HTTP]`、`[BT]` 和 `[ED2K]` 标记协议。先按 `task` 关联同一任务。行首是 Flutter 收到日志的本地时间，`ms` 是事件发生时距本次内核启动的毫秒数，重启后重新计时。

三种协议共用最近 128 条事件的缓冲区，连续相同事件合并为 `count`。事件随下一次本机管理响应分别通过 `http_events`、`bt_events`、`ed2k_events` 返回。退出前未取走的事件可能丢失。日志不包含链接、文件名、路径、内容哈希、令牌或远端地址。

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
| `tracker`、`dht` | Tracker 首次结算、状态或候选数变化时记录站点编号和结果。Empty 表示列表为空，Filtered 表示筛选后没有可用地址。DHT 记录响应和发布数量。 |
| `peer_attempt`、`bt_error` | 首次及每 64 次拨号记录一次候选数，结合握手或协议错误判断是否卡在连接阶段。 |
| `metadata`、`layout`、`first_verified` | 依次代表磁链元数据已校验、布局已绑定和首个新增片校验成功。直接添加种子时可跳过磁链阶段。 |
| `piece_timeout`、`resume`、`verify_failed` | 检查片号、在途数、继承字节及校验失败后的重下策略。 |

## BT 详细调试

在启动宿主进程前设置环境变量 `DOWNLOAD_KERNEL_BT_LOG=1` 即可把诊断写到标准错误。默认关闭，首次使用时读取一次。调试结束后移除该变量并重启宿主。日志包含相对时间、任务序号和阶段统计，省略原始链接、名称、路径、哈希、访问参数和远端地址。

| 事件 | 如何判断 |
| --- | --- |
| `magnet.parsed`、`magnet.trackers` | `tr` 是输入条数，`repaired` 是处理过粘贴转义的条数，`missing_port` 是缺端口的 UDP 提示数。`retained` 是去重、校验和截断后的数量。`excess` 表示超过 512 个上限后跳过的提示数。IPv6 数量是各协议中的子集 |
| `tracker.session`、`tracker.request`、`tracker.result`、`tracker.accepted` | 实际通告受访问策略和拨号额度限制。`tier` 从 1 开始。按稳定的 `index` 关联结果，记录通过本机策略的候选数及下次查询等待时间。公开磁链收到候选后仍继续轮询其它到期站点，已通告站点遵守重询间隔 |
| `peer.attempt`、`metadata.handshake`、`metadata.verified` | 每轮记录前 4 次和其后每 16 次拨号调度。握手成功后还要接收元数据并核对完整标识。`files` 不含 `padding` |
| `peer.connected`、`peer.first_request`、`peer.closed` | 正文连接握手、该连接首次发送块请求以及退出时对端是否仍阻塞请求。调度次数与实际建立的连接数分别统计 |
| `layout.bound`、`piece.first_verified`、`task.state`、`task.exit` | 文件授权、首个新增分片通过校验、任务状态变化和退出。实际进度查看 `/api/{clientId}/tasks/detail` 的 `view.task.written` 和 `view.task.verified` |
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
| POST `/api/{clientId}/tasks/changes` | 收到事件后按游标读取变化。无游标发 `{}`，有游标发 `{"cursor":"上次返回值"}`。返回 `cursor`、`reset`、去重后的 `task_ids`、增量列表摘要 `summaries`（仅在 `reset=false` 时返回）、删除标识 `removed` 及本次会话的 `bt_traffic` |
| POST `/api/{clientId}/tasks/inspect` | `{"task_id":[1,2]}`。返回详情和 `display`，已绑定的 BT 任务带文件映射。任务不存在时成功返回 `null` |
| POST `/api/{clientId}/tasks/add` | 普通链接提交 `{"link":"https://example.org/a","directory":"/absolute/dir"}`。结构化入口改传 `{"source":{…}}`。返回 `task_id`，HTTP 和 ED2K 另有实际路径 `output`，导入种子另有 `outputs` 及 `layout_revision` |
| POST `/api/{clientId}/tasks/lookup` | 可选的结构化查询，只接受 `{"source":{…}}`。HTTP 和 ED2K 使用请求的输出路径，导入种子使用 `request`，磁链使用 URI 和保存目录。命中返回当前回执，未命中返回 `null`。查询不创建任务、不改变暂停意图 |
| POST `/api/{clientId}/tasks/owned` | `{"paths":["/absolute/path"]}`。每批 1–256 条已存在的绝对路径，按序返回是否为登记输出或其祖先目录。包含保留的未选输出和旧布局登记的整片文件。新布局的内部片缓存不属于用户输出。无法确认时宿主应取消文件删除 |
| POST `/api/{clientId}/bt/preview` | Request.torrent 传原件，返回 fingerprint 和文件列表。添加时再次携带原件 |
| POST `/api/{clientId}/bt/layout` | `{"task_id":[1,2],"uri":"magnet:…","directory":"/absolute/dir"}`。核对原磁链和目录后查询或接续绑定。未就绪返回 `null`，已绑定返回 `files`、`outputs` 和 `layout_revision`。正常添加和恢复均由 Rust 主动安排绑定 |
| POST `/api/{clientId}/bt/selection` | `{"task_id":[1,2]}`。返回任务号、`layout_revision`、版本和隐私标志、`files`。文件含原始 `file_id`、相对路径分段 `path`、长度 `length` 和 `selected`。未选项仍在清单，填充项跳过。等待布局时成功返回 `null` |
| POST `/api/{clientId}/bt/selection/update` | `{"task_id":[1,2],"expected":[1,3],"selected":[0,2]}`。携带刚读取的布局版本和完整的原始文件编号集合。空集合、重复、越界或填充编号无效。旧版本返回 `Stale`。成功返回 `null`，发生修改后通过任务事件刷新详情 |
| POST `/api/{clientId}/bt/outputs` | `{"task_id":[1,2]}`。只读当前清单，返回 `task_id`、`layout_revision` 和非填充文件的 `outputs`。未选文件保留空位 |
| POST `/api/{clientId}/tasks/detail` | `{"task_id":[1,2]}`。返回原始状态、连接信息、跨启动统计 `metrics` 和本次运行的 `session_body.download`。HTTP 另含 `pieces`，无可恢复分片时为空数组。每片的 `start`、`end`、`written`、`next` 均为绝对字节位置，区间不含 `end`。实时进度用 `(written - start) / (end - start)`，完成用 `next == end`。BT 和 ED2K 另含 `session_body.upload`。不含 `display`，任务不存在时成功返回 `null` |
| POST `/api/{clientId}/bt/peers` | 仅本机。按任务号查询 BT 候选和历史，按地址及 V1/V2 分开统计。成功次数为交付有效元数据或校验分片的已结算连接数。查询不会发起拨号。 |
| POST `/api/{clientId}/bt/trackers` | `{"task_id":[1,2]}`。按寻址版本返回站点状态，暂停时仍可查询。查询不触发联网。驱动尚未加载时读取已保存的脱敏历史，没有记录时返回空列表 |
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

连接变化和正文结算可以独立触发对应任务的详情更新，即使写入量没有改变也会通知。仅 BT 套接字流量变化时，`task_ids` 可以为空，游标也可以不变。直接更新 `bt_traffic`，无需请求任何任务详情。单独发生这些变化时，内核按实例号记录变更，不遍历任务列表。



[`display`](src/api/tasks/display.rs) 中 `created` 为 Unix 毫秒，`path` 为保存父目录，`name` 为顶层名称，`directory` 标识顶层是否为目录。链接任务可带 `link`，种子导入可带 `key`。这些数据仅供已鉴权的管理端展示，禁止写入诊断日志。

BT 绑定后，`inspect` 的 `display.outputs`、`file_ids`、`lengths` 和 `verified_bytes` 逐项对应。未选文件的输出和已校验字节数都为 `null`，选中但尚无已校验分片的文件为 0。跨文件片只给每个已选文件累计该片覆盖的实际内容，填充区不占数组位置。改选、恢复和缺失文件重检时随断点一起重算，查询无需扫描分片或读取下载文件。

### 任务状态与计量

会话的 `kernel.task_states` 为 true 表示每项均有驱动状态。`GET /api/{clientId}/tasks` 提供轻量状态，Flutter 使用带展示信息的 `list` 和 `inspect`。列表使用同一批控制器快照，驱动状态在随后一次调度循环中采集，二者可能短暂处于不同阶段。

- `Offline`、`Blocked`、`Waiting` 分别表示离线、等待资源和等待重试。HTTP 的 `Waiting` 可能带上次请求的错误分类和状态码，任务会继续重试。只有 `Failed` 表示驱动本轮已终止，P2P 下载完成后也可能是分享失败。
- `AwaitingSource` 是底层驱动等待 Rust 恢复输入的内部状态。展示接口按任务意图映射为 `Queued`、`Paused` 或 `Completed`。输入不可用时可见 `Failed` 和 `failure_kind=source`。`Resolving` 等待元数据，`AwaitingLayout` 等待 Rust 绑定输出。暂停、删除和恢复受阻优先于布局分配。
- 下载目录临时离线或权限不足时，恢复目录后可对该任务点“继续”。内核等到下次获准调度才查文件。链接替换、元数据损坏等异常仍保留隔离。
- `view.task.written` 为用户所选内容去重写入量，`verified` 和 `recoverable` 包含从数据库恢复的已验证量和断点量，数值不代表本次启动已读盘复核。正文流量读取 `/api/{clientId}/traffic` 的同一任务层 `usage.transferred`，单位为字节，计入重试，内核重启清零。上传累计量 `view.task.uploaded` 可跨重启保留。连接和控制报文单独统计。

列表和详情的 `view.download_rate`、`view.upload_rate` 是当前正文速率，`view.max_download_rate`、`view.max_upload_rate` 是历史峰值，单位均为字节每秒。HTTP、BT 和 ED2K 共用控制器的采样逻辑。每个方向独立汇总同一任务所有连接的流量，约每 500 毫秒计算最近四个区间的总字节数除以实际总用时。断流时速率随窗口平滑回落，归零也会触发变更通知。暂停时结算最后一段，完成下载后仍可独立统计分享速率。

详情的 `metrics` 提供[跨会话统计](../src/controller/metrics.rs)，与当前运行的 `session_body` 分开。控制器通常每 5 秒批量保存变化的统计。重启时从 `task_resume.metrics` 恢复峰值和历史，重新建立测速窗口。异常退出可能漏掉最近一次提交后的增量。恢复进度依据 `task_resume.progress` 和任务完成状态。

| 字段 | 含义 |
| --- | --- |
| `total_size`、`selected_size`、`total_done` | 真实文件总大小、已选大小和已提交的选中内容字节数。BT 的总大小包含未选文件，排除协议填充。尚未解析的大小可为 `null` |
| `total_download`、`total_upload` | 累计收发正文，单位为字节。下载包含重试和跨文件片带来的额外字节 |
| `max_download_rate`、`max_upload_rate` | 平滑速率的历史峰值，单位为字节每秒 |
| `download_duration_ms`、`share_duration_ms` | 下载、可分享的累计时长，单位为毫秒 |
| `started_at_ms`、`completed_at_ms`、`updated_at_ms` | 统计记录的开始、完成及最近更新时间，使用 Unix 毫秒。开始和完成时间可缺省 |
| `speed_history` | 最多 100 个变化点，每项包含 Unix 毫秒 `at_ms` 及字节每秒 `download`、`upload`。相同的连续速度只记录一次，保留最近 50 个变化点，较早的点逐步合并 |

### BT 流量与连接周期

读取 `POST /api/{clientId}/tasks/changes` 或 `GET /api/{clientId}/session` 的 `bt_traffic`，或从 Rust 调用 `Bandwidth::bt_traffic()`。每项均含 `received`（下行）和 `sent`（上行），单位为字节。计数从本次引擎启动开始，跨任务和换网累加，重启清零。仅保留固定数量的计数器。通道之间独立采样，收发进行中各项采样时间可能略有差异。

| 字段 | 计量范围 |
| --- | --- |
| `tracker_http` | HTTP(S) Tracker 套接字，包括请求、响应、TLS 握手和密文 |
| `tracker_udp` | UDP Tracker 的 connect、announce、重试和已读到的无效回复 |
| `peer_tcp` | TCP Peer 的握手、MSE、元数据、PEX、请求、保活、数据块等 |
| `peer_utp` | µTP 套接字实际收发的 UDP 负载，包括 µTP 包头、确认和重发，不重复计算解出的字节流 |
| `dht` | BT DHT 发出和收到的 UDP 负载 |
| `total` | 以上五项逐方向相加，不含普通 HTTP 下载、ED2K 和本机管理 API |
| `body` | BT 正文限速器已结算的字节，单列对照。下载可能含尚未通过校验的块。不要将正文或 `control_*` 再加到 `total` |

套接字计量以成功读写的字节数为准。DNS、IP 和传输层首部、TCP 建连和纯 ACK、内核 TCP 重传、未读取或被截断的部分均不在范围内。分享为零时仍有上行请求。界面进度使用 `view.task.written`，校验量使用 `view.task.verified`，任务正文收发使用 `/api/{clientId}/traffic` 的任务层。Tracker 的 uploaded 和 downloaded 仍按任务正文通告。

需要评估一次完整下载时，使用独立引擎只运行一个任务。恢复前记录基线，下载完成时记录一次，停止分享及连接收尾后再记录一次。相邻快照相减即可分开下载阶段与后续分享。若通过 `engine_stop` 收尾，启用上述诊断并用 `traffic.final` 作末次快照。多个任务共享 DHT 和 µTP 端口，入站握手也可能无法归属任务，因此不能直接把引擎增量当成其中一个任务的用量。

- Tracker 按事件和间隔重新通告。HTTP(S) 每次建立连接，UDP 每次使用独立套接字，连接 ID 仅在当次交换中使用，60 秒后失效。常规间隔取服务端 interval，HTTP(S) 还取 min interval 的较大值，限制在 60 秒到 7 天。同一站点和寻址版本连续失败时，每次增加 30 秒，最长 30 分钟。原生配置对解析和每个地址的交换分别给 12 秒，通常先于 UDP 首次 15 秒重传计时到期。主动退出留给停止通告的总时间为 1 秒，不能保证送达。
- DHT 查找和 ED2K Server 登录分别按连续失败次数计时，每次增加 15 秒，最长 5 分钟。DHT 查找成功后清零，ED2K Server 在线满 1 分钟后清零。网络层对超时或不可达的路径固定冷却 3 秒。
- BT Peer 通常先拨 TCP，建连被拒、超时或不可达时才在剩余时限内尝试 µTP。新拨号和握手受 180 秒的会话期限及网络层更短的尝试期限约束。托管正文连接按实际进展回收，收到保活帧不能延长空闲期限。当前没有定时发送 BT 心跳。µTP 的确认、重传和零窗口探测由传输层处理。

### BT 质量统计

`GET /api/{clientId}/session` 的 `bt_quality` 由 Rust 在协议事件发生时累计，涵盖同一引擎内多个任务。重启清零，读取不会清零，不依赖日志开关。只保留固定分类和在途状态。该对象不含地址、任务编号、文件名或内容哈希，不会自动上报。

- `version` 为 1。`run` 是启动时临时生成的随机标识，`sequence` 是本次运行的快照序号，`elapsed_ms` 使用单调时钟。仅相同版本和相同非空 run 的递增序号可以做差。run 为空或发生变化时重新建立基线。
- `metadata` 统计通过候选 Peer 获取元数据的尝试、验证成功、取消和失败分类。`pex_added` 统计经过策略、容量和去重处理后新加入当前 PEX 表的地址。撤回后再次加入会重新计数。
- `direct`、`initiator`、`target` 分别统计托管文件任务的主动直连、主动协调和受邀协调。TCP 和 µTP 分别尝试会记两次直连。握手模式回退或 SYN 重传不另起一轮。`pending` 表示尚未确认身份或失败，`observing` 表示有下载需求且仍在等待首个有效分片。两者是当前值，不可当作累计次数。
- `requests` 记录 A 的会合请求。只有完整写出才记 `sent`。排队到期记 `unsent`，发出后无回复记 `timed_out`。B 的 `relay.queued` 每次会合计一次，`relay.connect_frames_sent` 对两端的通知分别计一次。C 的 `invitations` 只计接纳的邀请。三个角色各自统计，不能直接加在一起。

`rates` 仅统计本机作为 A 的结果。每项提供 `successes` 和 `settled`。区间成功率按两个快照之间新增的成功次数除以新增的结算次数计算。分母为零时显示“暂无样本”。取消和未结束的轮次不进入对应阶段的分母。

| 字段 | 成功条件 | 结算范围 |
|---|---|---|
| `response` | 收到匹配且仍获授权的 CONNECT | 已收到有效答复、被拒或发出后超时 |
| `connection` | 完成正确的 BT 身份握手 | 已写出的会合请求中，收到拒绝、等待超时、协调建连失败或成功 |
| `punch` | 完成正确的 BT 身份握手 | 首个协调 SYN 已实际发出，且建连成功或失败 |
| `download` | 该连接交付首个通过校验的选中分片 | 发起时有下载需求，且已被拒、超时、失败、交付首片或结束观察。排除纯做种 |

结果只描述协议路径。首次获得有效分片即可结算下载转化，后续保活或分享不重复计数。回环、局域网和公网样本应分别评估。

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

[BT 查重](src/api/tasks/duplicate.rs)先核对原请求，再以完整的 v1 或 v2 InfoHash 识别相同内容。两种哈希同时存在却互相矛盾时返回冲突。已建立清单的同目录任务沿用旧实例和进度，导入种子时按最后一次有效提交更新选择。公开磁链不能替换私有种子。以下情况会换实例。

- 同一内容改到其他目录。保留旧输出和内部片缓存，新任务按元数据复核可复用的交界片。普通片和旧进度不会直接复制。
- 导入种子补齐尚无文件清单的磁链。即使目录相同，也先退出旧实例，再按种子和本次选择建档。

旧实例移除和新实例建档分别提交。若新建失败，需查询最新列表确认状态，不能依靠旧回执恢复。

- ED2K 的 `source` 使用 `{"kind":"ed2k","link":"ed2k://…","output":"/absolute/file"}`。来源提示不直接授予访问权限。
- 本地种子先调用 `/api/{clientId}/bt/preview`。Rust 从同一份字节计算整文件 SHA-256 和预览，单份最多 16 MiB。每个服务只保留最近一次成功预览，预览本身不写任务库。确认时向 `/api/{clientId}/tasks/add` 提交 `source`，包含 `kind=imported_torrent`、`request`、`fingerprint`、`directory`、`name` 和 `selected`。后者使用预览中的原始 `file_id`，过滤填充后编号可能不连续。Flutter 用来源路径摘要、文件指纹和规范保存目录生成稳定的请求摘要 `request`。创建回执丢失可通过变更通知确认结果，或使用同一结构化来源查询 `lookup`，无需重读原件。`outputs` 按预览顺序返回，未选位置为 `null`。
- 新任务按完整文件树确定顶层。单个根文件直接保存，统一根目录沿用，多根才加包装目录。出现重名只改顶层，如 `a.tar（1）.gz`、`目录（1）`。HTTP 和 ED2K 单文件沿用同一编号方式。跨文件 Piece 在[内部缓存](../docs/bt-parts.md)中按片号单独存放，宿主无需创建或提交它。
- 公开磁链也可传结构化 `source`，例如 `{"kind":"public_magnet","uri":"magnet:…","directory":"/absolute/directory"}`。添加时即授权目录。Rust 按 InfoHash 先查已提交的交换元数据，未命中时从 Peer 获取并验证。后台绑定使用 `so` 作为初选，下载不依赖界面刷新。私有元数据禁止用于公开发现。
- `x.pe` 是公开磁链的直连候选，接受 IP 与端口，去重后最多 64 个。须满足宿主配置的全部 Peer 地址策略，沿用连接额度和退避。候选本身不代表连通或已取得资源。
- 数据库对同一组完整 InfoHash 只保留首份交换数据（原始 `info` 和必要的 `piece layers`）。种子的外层 Tracker 随导入实例保存。同哈希新任务不继承旧任务的 Tracker、Peer、选片和进度。
- `/api/{clientId}/bt/trackers` 的 `index` 按去重后的原始顺序从 1 开始编号，种子按层展开。`swarm` 为 `V1` 或 `V2`。`elapsed_ms` 包括解析和通告耗时，`peers` 只计通过本机策略的候选。每行还包含最近一次实际拨号的 `last_announce_at`（Unix 毫秒）、`interval`、`min_interval`、`retry_interval`（均为秒）以及 `seeders`、`leechers`。未收到的可选值为 `null`。运行状态和累计计数包括 `in_flight`、`next_at_ms`（Unix 毫秒）、`consecutive_failures`、`requests`、`successes`、`failures`、`timeouts`、`peers_received`、`peers_accepted` 和 `traffic.{received,sent}`。站点流量随任务快照累计，统计口径和本次启动的全局流量不同。早退和取消也计入已发生的收发。
- 添加 BT 任务时可在顶层传 `announce_after_complete`，新任务默认 `true`，重复添加时省略则维持原值。详情接口返回相同字段，未恢复来源时为 `null`。关闭后，已开始的会话在整种完成时通告 completed，再尽力发送 stopped。部分文件完成跳过 completed。此开关不关闭 Peer 分享、DHT 或 PEX。
- 启动配置可传 `start_offline: true`，允许宿主先下发网络和分享策略。Flutter 本机宿主采用此模式。启动只恢复未完成的下载任务。已完成任务只保留列表摘要和去重索引，首次联网、切换全局分享和同步分享倍率都不会自动恢复做种。
- `POST /api/{clientId}/online` 可同时传 `network_disabled` 和 `mobile_restricted`。主动禁网持续到显式传 `network_disabled: false`。仅传 `online: true` 无法解除主动禁网。`GET /api/{clientId}/session` 返回 `network_disabled` 和 `offline_reason`，后者为 `user_disabled`、`mobile_data_restricted`、`no_network` 或在线时的 null。离线保留任务暂停状态和本地管理接口，网络名额 5 秒内未归还时返回 Draining。
- BT Peer 调度按任务及寻址版本区分地址。连接失败、中断和下载超时每次增加 10 秒，最长 30 分钟。校验失败、infohash 不匹配和协议错误独立计数，每次增加 60 秒，最长 2 小时。取得有效元数据或通过整片校验后清零。本机策略拒绝后冷却 30 秒，不累计远端失败。暂停保留冷却，换网清理旧授权。每条下载连接只领取一个 Piece，片内最多 32 个在途 Block，仍受共享窗口限制。新请求等待首帧最多 30 秒，单个 Block 接收正文累计等待对端最多 60 秒。持续传输的托管连接无固定总寿命。
- `GET /api/{clientId}/session` 的 `network.sources` 统计已占用的来源名额。内建 BT 出站连接在同一任务、同一寻址版本、同一端点下共用一个候选名额。TCP、直接 µTP 和协调 µTP 各自保留路径授权和失败记录，路径总数受 `routes` 限制。物理连接、并发拨号、同 IP 和带宽限额仍分别执行。
- 公开 BT 任务在绑定元数据后可通过 PEX 引荐发现新节点。有效的 BEP 55 邀请、新引荐与普通候选轮流取用。普通直连在传输层失败后，一次性邀请可以在直连退避期间尝试协调。邀请失效或协调失败不会提前重试直连。身份错误、策略拒绝、无数据和资源限制继续生效。直接 µTP 建连被拒、超时或不可达时，可向在线引荐方请求协调，计入已有 Peer 通道流量。身份不匹配、握手失败、本机策略禁止或名额不足均不触发协调。仅开启 `bt_inbound` 才接受他人发起的会合，通告端口未绑定成功时不在扩展握手中声明。原生 App 不转发第三方地址，私有任务禁用此路径。
- 关闭入站仍可主动申请协调。多方引荐时优先选可观察到本机 UDP 地址的 µTP 对端。若 A 通过 TCP 主动连接本项目的 B 且没有声明可用端口，B 无法据此向 C 提供 A 的 UDP 地址。B 的诊断日志记录 `reason=missing_initiator_endpoint`，A 只记录实际收到的错误码。
- 暂停 BT 任务会停止该任务的 Tracker、DHT 查询、主动 PEX 通告和新拨号，撤销待处理的会合，取消在途请求，释放正文窗口和选片权。已握手的文件传输连接可短暂保留，仍计入连接数。暂停期间保留扩展编号和能力变更、处理已引荐地址的撤回，忽略新引荐。仍可收发取消、阻塞等控制帧，也可能收到已经发出的数据。需要断开全部连接时请用 `network_disabled`。
- BT 位图按片数校验帧长和尾部填充。位图较大时分段竞争控制字节令牌，整帧只计一次控制消息。控制预算按许可计费，实际传输流量仍读 `bt_traffic`。其他控制消息的单帧限制不变。
- 原生 BT 连接连续 180 秒没有正文收发进展时回收，暂停和继续分别重新计时。保活帧不延长时限。对端关闭、删除任务或禁网会提前释放连接，名额紧张时优先回收符合限制的暂停连接。继续时复用仍然可用的连接，其余按调度策略重连。
- 公开磁链按时间顺序调度。网络层对每个任务同时最多批准 12 个 Tracker 请求，Hybrid 两个版本共享，仍受总拨号和同 IP 等限制。原始 announce-list 保持分层，私有任务只用一个活动站点。增量更新不会重置已有地址的统计和冷却时间。暂停时加入首个 Tracker 会按已知寻址版本立即出现 `unchecked` 统计行，恢复前不发起通告。Hybrid 同一地址有两行，共用一个站点编号。任务库的 `task_resume` 按站点保存完整 URL，注意保护其中的访问参数。本机站点统计只显示协议、主机与端口，隐藏路径和查询参数。公开任务还有到期站点排队时，首次通告的 DNS 与全部 IP 共用一次尝试时限。原始链接和导入任务的 Tracker 都由 Rust 按实例恢复。常规统计约每 30 秒批量保存，暂停和正常退出时刷新。
- `state` 取值区分 `unchecked` 未检测、`blocked` 策略禁止、`timeout` 超时、`unreachable` 解析或连接失败、`rejected` 拒绝、`invalid_response` 回包无效、`empty` 正常响应但无节点、`filtered` 全部候选被过滤和 `available` 有可用候选。候选仍需实际拨号和握手。暂停、取消和本地额度耗尽不会将站点记为不可达。
- [调度时](../src/controller/worker/prepare.rs)检查登记输出。普通文件存在时沿用断点。缺失时撤销无法恢复的片，按原路径补建文件。已提交的 BT 交界片若可从[内部缓存](../docs/bt-parts.md)复核通过，可补写到缺失的输出。BT 和 ED2K 的恢复片在首次上传读取时还要复核，失败不发送。
- `view.recovery_blocked=true` 表示无法安全访问该任务的输出。本轮禁止下载或分享，保留暂停意图和断点。目录暂时不可用时，检查挂载点和访问权限后可以点“继续”。路径替换等其他受阻原因需排查修复后重启内核。可用 `Remove` 移除任务并保留文件。任务库损坏或数据库 I/O 错误仍可能阻止启动。
- `Resume` 保留其他范围的暂停意图。单任务 `Resume` 或开启单任务分享时，Rust 按实例读取必要的来源和授权，尝试重建失败的协议驱动或继续磁链布局。HTTP 失败也可单独使用 `/api/{clientId}/tasks/retry-http`。
