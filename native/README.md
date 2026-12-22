# 新下载内核的 Flutter 联调包

本包复用 [C 头文件](../include/download.h) 的 `engine_start`、`engine_stop` 和独立的[回环 HTTP 传输](../loopback/src/lib.rs)。业务 API 版本为 `/v1`，数据库位于宿主指定私有目录的 `kernel-trial/tasks.sqlite3`。宿主应使用独立配置，内核不会导入历史数据库。

**联调升级**　首次打开任务库会把 `user_version` 升至 5，旧内核将拒绝打开。升级前若需保留回退能力，请在引擎停止时一起备份任务库、下载文件和旧 `.parts`。已有无头整片文件转换期间需为新副本留出可用空间。新版采用[原始片号、长度和完整 Piece](../docs/bt-parts.md)，补选文件无需为较小片号挪动旧记录。

## 公开 BT 样本验收

[手动测试](src/api/tasks/bt_download/samples.rs)仅在测试构建中包含。准备 UTF-8 的 `magnet.txt`（每行一条公开磁链）或公开的 `.torrent` 文件。M01 对应第 1 行，T01 对应按文件名排序后的第 1 个种子。相同哈希组合标为同组，仍分别启动独立任务。仅在已确认可以公开发现的资源上启用联网，磁链在元数据到达前无法判断私有性。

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

- **Build Download Kernel** 只手动触发。勾选“全部平台”或任选一个至九个目标，两种选择互斥。空选直接报错。Linux、Windows、Android 各分 ARM64 和 x64。macOS 与 iOS 模拟器分别为双架构通用库，iOS 真机为 ARM64。
- 版本只改 [Cargo.toml](../Cargo.toml) 的 `workspace.package.version`，同时用 Cargo 更新并提交 `Cargo.lock`。工作流从这里生成 `kernel-v0.1.0` 一类标签。压缩包示例为 `kernel-v0.1.0-macos-universal.tar.gz`，里面只有 `download-kernel-macos-universal.dylib`。九个平台都使用 `download-kernel-` 前缀，避免解压时覆盖旧库。
- 同版本再次构建时沿用该 Release。先确认所选目标全部完成并检查包内容，临时上传并比对 SHA-256，再切换对应文件名。替换过程中遇到可处理的错误会尝试恢复旧文件。GitHub 多文件操作没有原子事务，强制中断或网络中断可能留下带运行编号的临时文件。未选平台保持原样，标签保留首次发布时指向的提交。新版本只包含已构建的平台，不复制旧包。
- 只有发布作业具有仓库写权限。`kernel-v*` 发布不修改 Latest 标记。不可变 Release 不允许原地替换，工作流遇到此配置会明确失败。
- 本地从仓库根目录执行 `python3 -B scripts/build_native.py macos-universal`。需先安装对应 Rust targets 和 SDK。输出在 `target/package/`。桌面包会实测动态库。iOS 包按每个目标架构链接最小 C 宿主，Android 包核对动态导出符号。移动包仍需真机或模拟器联测。
- 在 Linux 或 macOS 上本地构建 Android 时，将 `ANDROID_NDK_HOME` 指向 NDK 版本目录，安装 `aarch64-linux-android` 和 `x86_64-linux-android` 两个 Rust 目标。分别运行 `python3 -B scripts/build_native.py android-arm64` 与 `python3 -B scripts/build_native.py android-x64`，再从 Flutter 项目运行 `python3 -B scripts/fetch_native_libs.py --platform android --local`。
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
- **内核指标**来自 `/v1/session`。进程与内核先后采样，`stopped` 行的内核计数取自停止前最后一次查询。暂停可保留空闲 BT 连接，禁网且清空任务后仅保留本机管理端口，停止后应无套接字。比较同一负载各轮清空后的趋势，分配器可能保留已经释放的空间。

## 存储诊断

默认启用，与 BT 调试开关独立。Rust 向标准错误输出 `[storage]` 和单行 JSON。每个原生运行时还暂存最多 32 条去重后的事件，通过下一次已鉴权的管理响应附带可选数组 `storage_events`，取出后清空。后台故障可能随成功的轮询返回，宿主只按 `code` 判断当前请求的结果。服务启动前或停止后无法通过轮询送达的错误可查标准错误。

| 字段 | 含义 |
| --- | --- |
| `op`、`kind`、`code` | 操作、错误类别与系统原始错误码。`sqlite` 操作使用 SQLite 扩展码。没有底层错误码时为 null |
| `task`、`file` | 可用时提供任务序号和进程内文件代号。同一路径在一次运行中代号固定，不输出原始路径、下载地址、令牌或错误原文 |
| `offset`、`bytes` | 有读写范围时，记录文件内偏移和请求的字节数。实际已写入的进度以任务快照为准 |
| `fallback` | `true` 表示可选能力已降级。稀疏请求被拒绝或目录同步不受支持时继续。实际文件的创建、读写或同步失败时为 `false` |

Flutter 本机宿主写入应用文档目录的 `application/logs/log_YYYY-MM-DD.txt`。检索 `[引擎存储]` 查看内核事件，检索 `[宿主存储]` 查看 Flutter 创建目录、保存或恢复任务记录的故障。降级记为 WARN，真实存储错误记为 ERROR。若日志所在卷也无法写入，文件日志可能缺失，后续日志会在至少 30 秒后尝试重新打开文件。

**日志容量**　存储事件在 Rust 侧使用紧凑 JSON。以一次回归中的 28 条 `[storage]` 事件为样本，按 UTF-8 计入相同前缀和单个换行，保留全部字段后共 3,933 字节。相同事件改用空格分隔的 `key=value`（保留空值）为 3,263 字节。两者相差约 24 字节/条。此对比只衡量序列化格式，不包含回环 HTTP 封装或 Flutter 中文日志的时间戳与描述。BT 调试事件已有独立的文本格式。

## BT 诊断

在启动宿主进程前设置环境变量 `DOWNLOAD_KERNEL_BT_LOG=1` 即可把诊断写到标准错误。默认关闭，首次使用时读取一次。调试结束后移除该变量并重启宿主。日志包含相对时间、任务序号和阶段统计，省略原始链接、名称、路径、哈希、访问参数和远端地址。

| 事件 | 如何判断 |
| --- | --- |
| `magnet.parsed`、`magnet.trackers` | `tr` 是输入条数，`repaired` 是处理过粘贴转义的条数，`missing_port` 是缺端口的 UDP 提示数。`retained` 是去重、校验和截断后的数量。`excess` 表示超过 512 个上限后跳过的提示数。IPv6 数量是各协议中的子集 |
| `tracker.session`、`tracker.request`、`tracker.result`、`tracker.accepted` | 实际通告受访问策略和拨号额度限制。`tier` 从 1 开始。按稳定的 `index` 关联结果，记录通过本机策略的候选数及下次查询等待时间。公开磁链优先使用已取得的候选，60 秒仍无正文进展时继续尝试其它站点，绑定文件后重新计时 |
| `peer.attempt`、`metadata.handshake`、`metadata.verified` | 每轮记录前 4 次和其后每 16 次拨号调度。握手成功后还要接收元数据并核对完整标识。`files` 不含 `padding` |
| `peer.connected`、`peer.first_request`、`peer.closed` | 正文连接握手、该连接首次发送块请求以及退出时对端是否仍阻塞请求。调度次数与实际建立的连接数分别统计 |
| `layout.bound`、`piece.first_verified`、`task.state`、`task.exit` | 文件授权、首个新增分片通过校验、任务状态变化和退出。实际进度查看 `/v1/tasks/detail` 的 `view.task.written` 和 `view.task.verified` |
| `traffic.final` | 引擎正常退出时，在收尾流程之后记录下表中的 BT 累计字节，包含实际发生的停止通告 |

仅对 `tr` 的粘贴文本还原 `http\://`、`https\://`、`udp\://` 及其主机部分的 `\.` 和 `]\:`。访问参数沿用原有百分号解码规则。UDP 未指定端口时跳过该提示。原始磁链仍用于计算任务指纹，`dn` 仅供界面在获取元数据前显示。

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
  final tasks = await http.read('v1/tasks', null, (v) => v as List);
  // 例子中仅查询。页面使用时由服务持有 http 和 host，退出时再关闭。
} finally {
  http.close();
  host.stop();
}
```

启动配置中 `client_id`、`document_path` 必填，`EngineHost` 自动追加随机的 64 位十六进制 `auth_token`。同配置热重启更换令牌和端口。更换目录、身份或策略须先停止。原生调用成功返回本机 IPv4 端口，参数错误返回 -3，存储或启动失败返回 -5 或 -1。必须在同步宿主线程调用 C 入口。宿主应为不同用户提供不同的私有目录。

| 选项 | 语义 |
|---|---|
| `max_concurrent_downloads`、`max_retries` | 默认 20 个下载名额、HTTP 重试 0 次。下载名额取 1–256 |
| `bt_port`、`bt_bootstrap` | BT 任务须提供宿主对外通告端口。可提供 DHT 引导 IPv4 地址数组。私有种子只允许 Tracker 发现 |
| `ed2k_port`、`ed2k_servers`、`kad_bootstrap`、`ed2k_peers` | ED2K 任务须提供通告端口。按需显式提供服务器、Kad 和直连来源的 IPv4 地址数组。该配置对本次启动的所有 ED2K 任务生效 |
| `bt_inbound`、`ed2k_inbound` | 两个布尔开关均默认关闭。开启时对应的通告端口必须为 1024–65535，同时开启时端口必须不同。修改后重启内核生效 |
| `loopback_only` | 默认关闭。打开后仅允许回环测试来源，适合本机验收 |

地址使用 `IP:端口`，每类最多 64 个。BT 下载和磁链解析优先使用 TCP，连接被拒绝、超时或不可达时按剩余时限尝试一次 µTP。握手内容不匹配、正文校验错误和策略拒绝不会触发回退。关闭入站时仍可在出站连接上双向传输。内核不内置公网节点清单。未接入旧版代理和移动网络设置。禁止把旧版 `seed_ratio_limit` 作为默认策略发送。BT 和 ED2K 新任务默认无限分享。宿主应在网络不可用或蜂窝策略禁止时关闭在线状态。

启用入站时，ED2K 在相应端口绑定 IPv4 TCP，BT 在同一通告端口号独立绑定 IPv4 TCP 和 UDP（µTP）。默认绑定 `0.0.0.0` 并仅接收符合公网地址策略的来源。测试模式 `loopback_only` 只绑定 `127.0.0.1`。监听共用 32 个入站名额，启用 ED2K 时为回调预留 2 个。BT 只分派公开任务。ED2K 处理普通文件请求和本轮下载回连，不自动分派缺少文件标识的上传邀请。离线时保留 TCP 监听，拒绝新会话，关闭 µTP 端口。重新上线或切换网络时重新绑定 UDP。通告端口冲突时允许出站 µTP 回退到临时端口，该端口不接收入站。退出内核释放端口。没有自动路由器映射。

## 管理协议

直连 `http://127.0.0.1:<端口>`，请求头使用 `Authorization: Bearer <auth_token>`。回复为 `{code,msg,data}`，0 表示成功，其他值表示失败。HTTP 401 代表令牌错误。不要向日志输出原始任务链接、令牌或配置。下表中的 ID 按返回的两个整数原样传回，禁止用列表下标代替。

| 方法与路径 | 请求与返回 |
|---|---|
| GET `/v1/session` | 在线状态、暂停范围、名额、网络和窗口用量。`inbound.bt`（TCP）、`inbound.bt_utp`（UDP）和 `inbound.ed2k`（TCP）分别返回 `disabled`、`listening` 或 `unavailable`。已注册的端口离线时返回 `waiting`，µTP 在 BT 暂停时也返回 `waiting`。端口绑定失败只影响对应的入站路径。监听成功仅表示本地已绑定 |
| GET `/v1/tasks` | 列表元素含 `task_id` 与 `view`。进度和分享状态见 `view.task`。BT、ED2K 驱动失败时另含 `state="Failed"`，已下载完成时也可据此重试分享。输出复核受阻见 `view.recovery_blocked` |
| POST `/v1/tasks/add` | `{"paused":true,"source":{"kind":"http","url":"https://example.org/a","output":"/absolute/path/a"}}`。返回任务 ID。HTTP 另返回实际文件路径 |
| POST `/v1/tasks/restore` | `{"task_id":[1,2],"source":{"kind":"http","url":"https://example.org/a"}}`。按原实例重新授权，不重建已删除任务 |
| POST `/v1/tasks/detail` | `{"task_id":[1,2]}`。返回任务、驱动状态和连接信息 |
| POST `/v1/bt/trackers` | `{"task_id":[1,2]}`。按寻址版本返回站点状态，暂停时仍可查询。查询不触发联网，尚未恢复来源的任务返回空列表 |
| POST `/v1/bt/trackers/update` | `{"task_id":[1,2],"urls":["https://example.org/announce"],"announce_after_complete":false}`。地址和开关可分别更新。返回 `added`、`duplicated`、`invalid`、`blocked`、`exceeded`、`total` 和当前开关。私有任务禁止外加站点 |
| POST `/v1/tasks/retry-http` | `{"task_id":[1,2]}`。重试已经失败的 HTTP 任务 |
| POST `/v1/commands` | `{"command":{"Pause":{"Task":[1,2]}}}`。返回 `operation_id` 与当前 `phase` |
| POST `/v1/operations` | `{"operation_id":[1,3]}`。等待 `{"Finished":{"Ok":"Applied"}}` 后再读取依赖状态，遇到 Err 或 Unconfirmed 时报告失败。不要自动重发超时的写请求 |
| POST `/v1/limits` | `{"scope":{"Direction":"Download"}}`。查限速版本、当前限制、流量和等待者 |
| POST `/v1/traffic` | `{"task_id":[1,2],"direction":"Download"}`。查任务经过的各层限制 |
| POST `/v1/online`、`/v1/network-changed` | 前者提交 `{"online":false}` 停止外部传输并关闭入站端口，后者提交 `{}` 使旧路径失效 |

### BT 流量与连接周期

读取 `GET /v1/session` 的 `bt_traffic`，或从 Rust 调用 `Bandwidth::bt_traffic()`。每项均含 `received`（下行）和 `sent`（上行），单位为字节。计数从本次引擎启动开始，跨任务和换网累加，重启清零。仅保留固定数量的计数器。通道之间独立采样，收发进行中各项采样时间可能略有差异。

| 字段 | 计量范围 |
| --- | --- |
| `tracker_http` | HTTP(S) Tracker 套接字，包括请求、响应、TLS 握手和密文 |
| `tracker_udp` | UDP Tracker 的 connect、announce、重试和已读到的无效回复 |
| `peer_tcp` | TCP Peer 的握手、MSE、元数据、PEX、请求、保活、数据块等 |
| `peer_utp` | µTP 套接字实际收发的 UDP 负载，包括 µTP 包头、确认和重发，不重复计算解出的字节流 |
| `dht` | BT DHT 发出和收到的 UDP 负载 |
| `total` | 以上五项逐方向相加，不含普通 HTTP 下载、ED2K 和本机管理 API |
| `body` | BT 正文限速器已结算的字节，单列对照。下载可能含尚未通过校验的块。不要将正文或 `control_*` 再加到 `total` |

套接字计量以成功读写的字节数为准。DNS、IP 和传输层首部、TCP 建连和纯 ACK、内核 TCP 重传、未读取或被截断的部分均不在范围内。分享为零时仍有上行请求。任务进度使用 `view.task.verified`，任务正文收发使用 `/v1/traffic` 的任务层。Tracker 的 uploaded 和 downloaded 仍按任务正文通告。

需要评估一次完整下载时，使用独立引擎只运行一个任务。恢复前记录基线，下载完成时记录一次，停止分享及连接收尾后再记录一次。相邻快照相减即可分开下载阶段与后续分享。若通过 `engine_stop` 收尾，启用上述诊断并用 `traffic.final` 作末次快照。多个任务共享 DHT 和 µTP 端口，入站握手也可能无法归属任务，因此不能直接把引擎增量当成其中一个任务的用量。

- Tracker 按事件和间隔重新通告。HTTP(S) 每次建立连接，UDP 每次使用独立套接字，连接 ID 仅在当次交换中使用，60 秒后失效。常规间隔取服务端 interval，HTTP(S) 还取 min interval 的较大值，限制在 60 秒到 7 天。失败按站点从 15 秒指数退避到 1 小时。原生配置对解析和每个地址的交换分别给 12 秒，通常先于 UDP 首次 15 秒重传计时到期。主动退出留给停止通告的总时间为 1 秒，不能保证送达。
- BT Peer 通常先拨 TCP，建连被拒、超时或不可达时才在剩余时限内尝试 µTP。新拨号和握手受 180 秒的会话期限及网络层更短的尝试期限约束。托管正文连接按实际进展回收，收到保活帧不能延长空闲期限。当前没有定时发送 BT 心跳。µTP 的确认、重传和零窗口探测由传输层处理。

### BT 质量统计

`GET /v1/session` 的 `bt_quality` 由 Rust 在协议事件发生时累计，涵盖同一引擎内多个任务。重启清零，读取不会清零，不依赖日志开关。只保留固定分类和在途状态。该对象不含地址、任务编号、文件名或内容哈希，不会自动上报。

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

以下为 `command` 字段值。ID 仅作示例。对已受理操作的相同参数查询可以附原 `operation_id`，参数不符会报冲突。

| 操作 | 值 |
|---|---|
| 暂停、恢复 | `{"Pause":"All"}`、`{"Resume":{"Protocol":"Bt"}}`、`{"Resume":{"Task":[1,2]}}` |
| 删除 | `{"Remove":[1,2]}` 保留用户文件，`{"Purge":[1,2]}` 清理当前选中的输出。两者都清理任务的 `.parts` |
| BT 改选文件 | `{"SelectBt":{"task":[1,2],"outputs":[null,"/absolute/b"]}}`。按预览顺序给出完整映射，等待操作成功再保存新映射。不能直接修改仍选中的文件路径 |
| 分享 | `{"Sharing":[[1,2],false]}`、`{"Policy":[[1,2],{"Ratio":3}]}`、`{"Policy":[[1,2],"Unlimited"]}` |
| 并发、优先级 | `{"SetSlots":{"downloads":8,"uploads":4}}`、`{"Priority":[[1,2],10]}` |
| 共享下行限速 | `{"SetLimit":{"scope":{"Direction":"Download"},"expected":null,"limit":{"Rate":{"bytes_per_second":1048576,"burst":65536}}}}`。再次修改需传 `saved.revision`，取消上限使用 `"Unlimited"` |

### BT 与 ED2K

- ED2K 的 `source` 使用 `{"kind":"ed2k","link":"ed2k://…","output":"/absolute/file"}`。来源提示不直接授予访问权限。
- 种子先 POST `/v1/bt/files` 并传 `{"torrent_path":"/absolute/sample.torrent"}`。返回的 `files` 只列真实文件，含原始 `file_id`、路径、长度和建议的 `selected`。文件 ID 从 0 开始，过滤填充后可能不连续。按返回数组顺序提交 `{"kind":"torrent","torrent_path":"/absolute/sample.torrent","outputs":[null,"/absolute/b"]}`。每项为已授权的输出绝对路径或 `null`，至少选一个，不能缩短数组或为填充传路径。
- 跨多个真实文件且与选中项相交的 Piece 在首个选中输出的父目录保存到任务专属的 [整片文件](../docs/bt-parts.md)。即使全选也保留。宿主无需创建或传入此文件。取消选择保留该文件此前已写的用户输出。
- 公开磁链传 `{"kind":"public_magnet","uri":"magnet:…","directory":"/absolute/directory"}`。进入 `AwaitingLayout` 后，POST `/v1/bt/files` 并传 `{"task_id":[1,2],"uri":"magnet:…"}`。可选的原始 `uri` 用于核验磁链并按 `so` 计算初选，缺省时全部选中。再 POST `/v1/bt/bind`，传 `{"task_id":[1,2],"torrent_path":"/absolute/archive.torrent","outputs":["/absolute/file"]}`。绑定前只在宿主明确指定的位置保存已核验元数据。
- `/v1/bt/trackers` 的 `index` 按去重后的原始顺序从 1 开始编号，种子按层展开。`swarm` 为 `V1` 或 `V2`。`elapsed_ms` 包括解析和通告耗时，`peers` 只计通过本机策略的候选。每站返回 `in_flight`、`next_at_ms`（Unix 毫秒）、`consecutive_failures`、`requests`、`successes`、`failures`、`timeouts`、`peers_received`、`peers_accepted` 和 `traffic.{received,sent}`。站点流量随任务快照累计，统计口径和本次启动的全局流量不同。早退和取消也计入已发生的收发。
- 添加 BT 任务时可在与 `source` 同级传 `announce_after_complete`，默认 `true`。详情接口返回相同字段，未恢复来源时为 `null`。关闭后，已开始的会话在整种完成时通告 completed，再尽力发送 stopped。部分文件完成跳过 completed。此开关不关闭 Peer 分享、DHT 或 PEX。
- 启动配置可传 `start_offline: true`，等待宿主恢复任务和下发网络策略后再开放端口。Flutter 在移动端和桌面端都使用该模式。
- `POST /v1/online` 可同时传 `network_disabled` 和 `mobile_restricted`。主动禁网持续到显式传 `network_disabled: false`。仅传 `online: true` 无法解除主动禁网。`GET /v1/session` 返回 `network_disabled` 和 `offline_reason`，后者为 `user_disabled`、`mobile_data_restricted`、`no_network` 或在线时的 null。离线保留任务暂停状态和本地管理接口，网络名额 5 秒内未归还时返回 Draining。
- BT Peer 调度按任务及寻址版本区分地址。建连失败、无响应和协议错误分别退避。收到错误的 infohash 后至少等待 5 分钟，反复失败时指数退避，最长 2 小时。本机策略拒绝后冷却 30 秒，不累计远端失败。暂停保留冷却，换网清理旧授权。每条下载连接只领取一个 Piece，片内最多 32 个在途 Block，仍受共享窗口限制。新请求等待首帧最多 30 秒，单个 Block 接收正文累计等待对端最多 60 秒。持续传输的托管连接无固定总寿命。
- `GET /v1/session` 的 `network.sources` 统计已占用的来源名额。内建 BT 出站连接在同一任务、同一寻址版本、同一端点下共用一个候选名额。TCP、直接 µTP 和协调 µTP 各自保留路径授权和失败记录，路径总数受 `routes` 限制。物理连接、并发拨号、同 IP 和带宽限额仍分别执行。
- 公开 BT 任务在绑定元数据后可通过 PEX 引荐发现新节点。有效的 BEP 55 邀请、新引荐与普通候选轮流取用。普通直连在传输层失败后，一次性邀请可以在直连退避期间尝试协调。邀请失效或协调失败不会提前重试直连。身份错误、策略拒绝、无数据和资源限制继续生效。直接 µTP 建连被拒、超时或不可达时，可向在线引荐方请求协调，计入已有 Peer 通道流量。身份不匹配、握手失败、本机策略禁止或名额不足均不触发协调。仅开启 `bt_inbound` 才接受他人发起的会合，通告端口未绑定成功时不在扩展握手中声明。原生 App 不转发第三方地址，私有任务禁用此路径。
- 关闭入站仍可主动申请协调。多方引荐时优先选可观察到本机 UDP 地址的 µTP 对端。若 A 通过 TCP 主动连接本项目的 B 且没有声明可用端口，B 无法据此向 C 提供 A 的 UDP 地址。B 的诊断日志记录 `reason=missing_initiator_endpoint`，A 只记录实际收到的错误码。
- 暂停 BT 任务会停止该任务的 Tracker、DHT 查询、主动 PEX 通告和新拨号，撤销待处理的会合，取消在途请求，释放正文窗口和选片权。已握手的文件传输连接可短暂保留，仍计入连接数。暂停期间保留扩展编号和能力变更、处理已引荐地址的撤回，忽略新引荐。仍可收发取消、阻塞等控制帧，也可能收到已经发出的数据。需要断开全部连接时请用 `network_disabled`。
- BT 位图按片数校验帧长和尾部填充。位图较大时分段竞争控制字节令牌，整帧只计一次控制消息。控制预算按许可计费，实际传输流量仍读 `bt_traffic`。其他控制消息的单帧限制不变。
- 原生 BT 连接连续 180 秒没有正文收发进展时回收，暂停和继续分别重新计时。保活帧不延长时限。对端关闭、删除任务或禁网会提前释放连接，名额紧张时优先回收符合限制的暂停连接。继续时复用仍然可用的连接，其余按调度策略重连。
- 公开磁链按时间顺序调度。网络层对每个任务最多批准 10 个 Tracker 请求，Hybrid 两个版本共享，仍受总拨号和同 IP 等限制。原始 announce-list 保持分层，私有任务只用一个活动站点。增量更新不会重置已有地址的统计和冷却时间。暂停时加入首个 Tracker 会按已知寻址版本立即出现 `unchecked` 统计行，恢复前不发起通告。Hybrid 同一地址有两行，共用一个站点编号。任务库保存手动新增的完整 URL，注意保护其中的访问参数。原始来源由宿主重传。常规统计约每 30 秒批量保存，暂停和正常退出时刷新。
- `state` 取值区分 `unchecked` 未检测、`blocked` 策略禁止、`timeout` 超时、`unreachable` 解析或连接失败、`rejected` 拒绝、`invalid_response` 回包无效、`empty` 正常响应但无节点、`filtered` 全部候选被过滤和 `available` 有可用候选。候选仍需实际拨号和握手。暂停、取消和本地额度耗尽不会将站点记为不可达。
- `view.recovery_blocked=true` 表示本次启动无法读写或复核该任务的输出。宿主应提示检查挂载点和访问权限，修复后重启内核再复核。保留原暂停意图及恢复证据，本轮不授权下载或分享。可用 `Remove` 移除任务并保留真实文件。任务库损坏、数据库 I/O 错误仍会阻止启动。
- `Resume` 仅解除指定范围的暂停。BT 和 ED2K 驱动进入 `Failed` 后，用户手动重试时需先用原编号和完整来源调用 `/v1/tasks/restore`。核对返回的任务号及驱动状态后，再向同一任务发送 `Resume`。不自动解除协议或全局暂停。HTTP 的 `Failed` 仍使用 `/v1/tasks/retry-http`。
- 重启后由宿主重新提供来源。HTTP 恢复时省略 `output`。普通种子使用最近一次成功选择的 `outputs`，保留所有空位。ED2K 沿用原映射。已绑定的磁链传 `kind=bound_magnet` 并附上原 `uri`、`directory`、归档的 `torrent_path` 与 `outputs`。尚未绑定的磁链按原 `public_magnet` 恢复。
- 如果 `public_magnet` 记录对应的 `view.task.selected_size` 已非空（包括 0），说明磁链已经绑定。此时 POST `/v1/bt/files`，同时传 `task_id`、添加时完整的 `uri`、原 `directory` 与归档 `torrent_path`。查询会核验来源、实例及最小种子，再返回已提交的 `outputs` 与对应的 `files`。两者都跳过填充，未选文件的路径为 `null`。只读查询不会启动任务。宿主原子保存 `bound_magnet` 记录，再按驱动状态决定是否恢复。绑定超时后先读详情，禁止猜测文件名或直接重发绑定。
