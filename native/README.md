# 新下载内核的 Flutter 联调包

本包复用 [C 头文件](../include/download.h) 的 `engine_start`、`engine_stop` 和独立的[回环 HTTP 传输](../loopback/src/lib.rs)。业务 API 版本为 `/v1`，数据库位于宿主指定私有目录的 `kernel-trial/tasks.sqlite3`。宿主应使用独立配置，内核不会导入历史数据库。

## Actions

- **Build Download Kernel** 只手动触发。勾选“全部平台”或任选一个至九个目标，两种选择互斥。空选直接报错。Linux、Windows、Android 各分 ARM64 和 x64。macOS 与 iOS 模拟器分别为双架构通用库，iOS 真机为 ARM64。
- 版本只改 [Cargo.toml](../Cargo.toml) 的 `workspace.package.version`，同时用 Cargo 更新并提交 `Cargo.lock`。工作流从这里生成 `kernel-v0.1.0` 一类标签。压缩包示例为 `kernel-v0.1.0-macos-universal.tar.gz`，里面只有 `download-kernel-macos-universal.dylib`。九个平台都使用 `download-kernel-` 前缀，避免解压时覆盖旧库。
- 同版本再次构建时沿用该 Release。先确认所选目标全部完成并检查包内容，临时上传并比对 SHA-256，再切换对应文件名。替换过程中遇到可处理的错误会尝试恢复旧文件。GitHub 多文件操作没有原子事务，强制中断或网络中断可能留下带运行编号的临时文件。未选平台保持原样，标签保留首次发布时指向的提交。新版本只包含已构建的平台，不复制旧包。
- 只有发布作业具有仓库写权限。`kernel-v*` 发布不修改 Latest 标记。不可变 Release 不允许原地替换，工作流遇到此配置会明确失败。
- 本地从仓库根目录执行 `python3 -B scripts/build_native.py macos-universal`。需先安装对应 Rust targets 和 SDK。输出在 `target/package/`。桌面包会实测动态库。iOS 包按每个目标架构链接最小 C 宿主，Android 包核对动态导出符号。移动包仍需真机或模拟器联测。
- Windows 在对应架构的 [Visual Studio 开发人员命令提示符](https://learn.microsoft.com/zh-cn/cpp/build/building-on-the-command-line)中执行 `python -B scripts/build_native.py windows-x64` 或 `python -B scripts/build_native.py windows-arm64`。用 `where.exe link.exe` 确认首项位于 MSVC 工具目录。工作流通过 `vswhere.exe` 定位 `vcvarsall.bat`，在同一个 `cmd` 会话中初始化、检查链接器并构建，避免 Git Bash 选中 Git 自带的同名程序。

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
| `loopback_only` | 默认关闭。打开后仅允许回环测试来源，适合本机验收 |

地址使用 `IP:端口`。当前宿主支持出站连接及其双向传输，不自动开放入站端口，不内置公网节点清单。通告端口和可达性由宿主负责。未接入旧版代理和移动网络设置。禁止把旧版 `seed_ratio_limit` 作为默认策略发送。BT 和 ED2K 新任务默认无限分享。宿主应在网络不可用或蜂窝策略禁止时关闭在线状态。

## 管理协议

直连 `http://127.0.0.1:<端口>`，请求头使用 `Authorization: Bearer <auth_token>`。回复为 `{code,msg,data}`，0 表示成功，其他值表示失败。HTTP 401 代表令牌错误。不要向日志输出原始任务链接、令牌或配置。下表中的 ID 按返回的两个整数原样传回，禁止用列表下标代替。

| 方法与路径 | 请求与返回 |
|---|---|
| GET `/v1/session` | 在线状态、暂停范围、名额、网络和窗口用量 |
| GET `/v1/tasks` | 列表元素含 `task_id` 与 `view`。进度和分享状态见 `view.task` |
| POST `/v1/tasks/add` | `{"paused":true,"source":{"kind":"http","url":"https://example.org/a","output":"/absolute/path/a"}}`。返回任务 ID。HTTP 另返回实际文件路径 |
| POST `/v1/tasks/restore` | `{"task_id":[1,2],"source":{"kind":"http","url":"https://example.org/a"}}`。按原实例重新授权，不重建已删除任务 |
| POST `/v1/tasks/detail` | `{"task_id":[1,2]}`。返回任务、驱动状态和连接信息 |
| POST `/v1/tasks/retry-http` | `{"task_id":[1,2]}`。重试已经失败的 HTTP 任务 |
| POST `/v1/commands` | `{"command":{"Pause":{"Task":[1,2]}}}`。返回 `operation_id` 与当前 `phase` |
| POST `/v1/operations` | `{"operation_id":[1,3]}`。等待 `{"Finished":{"Ok":"Applied"}}` 后再读取依赖状态，遇到 Err 或 Unconfirmed 时报告失败。不要自动重发超时的写请求 |
| POST `/v1/limits` | `{"scope":{"Direction":"Download"}}`。查限速版本、当前限制、流量和等待者 |
| POST `/v1/traffic` | `{"task_id":[1,2],"direction":"Download"}`。查任务经过的各层限制 |
| POST `/v1/online`、`/v1/network-changed` | 前者提交 `{"online":false}`，后者提交 `{}` 使旧路径失效 |

### 用户命令

以下为 `command` 字段值。ID 仅作示例。对已受理操作的相同参数查询可以附原 `operation_id`，参数不符会报冲突。

| 操作 | 值 |
|---|---|
| 暂停、恢复 | `{"Pause":"All"}`、`{"Resume":{"Protocol":"Bt"}}`、`{"Resume":{"Task":[1,2]}}` |
| 删除 | `{"Remove":[1,2]}` 保留文件，`{"Purge":[1,2]}` 清理登记的文件 |
| 分享 | `{"Sharing":[[1,2],false]}`、`{"Policy":[[1,2],{"Ratio":3}]}`、`{"Policy":[[1,2],"Unlimited"]}` |
| 并发、优先级 | `{"SetSlots":{"downloads":8,"uploads":4}}`、`{"Priority":[[1,2],10]}` |
| 共享下行限速 | `{"SetLimit":{"scope":{"Direction":"Download"},"expected":null,"limit":{"Rate":{"bytes_per_second":1048576,"burst":65536}}}}`。再次修改需传 `saved.revision`，取消上限使用 `"Unlimited"` |

### BT 与 ED2K

- ED2K 的 `source` 使用 `{"kind":"ed2k","link":"ed2k://…","output":"/absolute/file"}`。来源提示不直接授予访问权限。
- 种子先 POST `/v1/bt/files` 并传 `{"torrent_path":"/absolute/sample.torrent"}`。宿主确认真实文件的绝对路径，按返回顺序提交 `{"kind":"torrent","torrent_path":"/absolute/sample.torrent","outputs":["/absolute/file"]}`。虚拟填充由内核生成，文件名只作展示。
- 公开磁链传 `{"kind":"public_magnet","uri":"magnet:…","directory":"/absolute/directory"}`。进入 `AwaitingLayout` 后，POST `/v1/bt/files` 并传 `{"task_id":[1,2]}`。再 POST `/v1/bt/bind`，传 `{"task_id":[1,2],"torrent_path":"/absolute/archive.torrent","outputs":["/absolute/file"]}`。绑定前只在宿主明确指定的位置保存已核验元数据。
- 重启后由宿主重新提供来源。HTTP 恢复时省略 `output`。普通种子和 ED2K 沿用原映射。已绑定的磁链传 `kind=bound_magnet` 并附上原 `uri`、`directory`、归档的 `torrent_path` 与 `outputs`。尚未绑定的磁链按原 `public_magnet` 恢复。
