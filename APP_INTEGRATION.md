# Flutter 与 Rust 下载器接口

## 启动和连接

原生端只通过 `engine_start` 和 `engine_stop` 启停本机服务，签名见 `include/download.h`。Flutter 用 Arena 分配以 NUL 结尾的 UTF-8 配置，Rust 只在调用期间借用它。启动时增加一个 64 位十六进制字符串 `auth_token`。成功返回回环地址的监听端口，负值表示失败。Flutter 热重启时需要使用新端口和新令牌。Web 端通过同源的 `/api/` 连接已运行的服务。

任务请求走 HTTP。原生端使用 `Authorization: Bearer <token>`，不要记录这个请求头。HTTP 200 表示服务已响应，还要检查 JSON 中的 `code`。0 表示成功，1 表示服务异常，3 表示参数有误，5 表示任务不存在或操作失败。失败时 `data` 为 null，`msg` 供调用方展示。

| 操作 | 接口 | 使用要点 |
| --- | --- | --- |
| 更新设置 | `POST /config` | 和启动时使用同一组配置字段，不含令牌。运行期间不能切换 `client_id` 或 `document_path` |
| 解析和添加 | `POST /tasks/parse`、`POST /tasks/add` | 解析返回资源信息，只有添加时需要绝对目录 `save_path` |
| 暂停、继续和删除 | `POST /tasks/pause`、`POST /tasks/resume`、`POST /tasks/delete` | 原样传回任务的 `app_id`、`protocol` 和 `task_id`。成功时 `data` 为 null |
| 列表和详情 | `GET /tasks`、`POST /tasks/detail` | 列表和增量只返回摘要。文件、分片和速率历史按需查详情 |
| 目录浏览 | `POST /tasks/files` | 只读 `directory` 当前层。文件保留大小和未完成状态，省略 `segments`，不递归统计文件夹大小 |

配置字段及单位见 `src/config.rs`。HTTP 任务以规范化后的原始 URL 为标识，重定向不改变任务身份。BT 任务使用 infohash。再次添加 BT 任务时，`file_selection` 缺省或为 null 会保留原选择，空数组表示全选。

## 下载设置

Flutter 在启动和 `POST /config` 时都发送完整配置。切换网络时沿用最近一次成功的设置。Web 控制端沿用下载设备的配置。

| 字段 | 约定 |
| --- | --- |
| `proxy` | 省略或 `null` 关闭代理。开启时传对象，如 `{"type":"socks5","host":"127.0.0.1","port":1080}`。类型为 `http` 或 `socks5`，IPv6 主机不带方括号。需要认证时一起传 `username` 和 `password` |
| `trackers` | UDP、HTTP 或 HTTPS 地址数组。设为 `[]` 或省略时移除自定义地址，保留原始 Tracker |
| `dl_rate_limit`、`ul_rate_limit` | 预留给 Rust 宿主，Flutter 暂不下发。前者分别限制 HTTP 和 BT 下载，后者限制 BT 会话上传，单位为字节/秒，省略或 0 表示不限速 |

HTTP 下载与 BT 会话共用代理。Flutter 到本机引擎的请求始终直连。代理变更时，旧的 HTTP 链接探测会取消，进行中的下载重新排队，有可用断点时续传，顺序下载从头开始。BT 会话保留任务句柄并重连。HTTP 代理不承载 UDP，不能依赖它进行 DHT 发现。代理配置无效时返回参数错误，不能自动切回直连。日志只记录代理类型、是否变更和 Tracker 数量。

自定义 Tracker 只补充已确认公开的种子。磁力在拿到元数据前沿用原有发现方式，避免向附加 Tracker 发送私有种子的 infohash。更新列表时同步现有公开任务，附加地址不写入种子归档。

## 列表同步

第一次先请求 `GET /heartbeat` 记下 `index`，再读取完整列表。之后每 500 毫秒用 `GET /heartbeat?after=<index>` 确认已经处理的游标。索引变化时请求 `POST /tasks/query`，请求体为 `{"after": <index>}`，合并返回的 `tasks` 后采用这批结果的 `index`。同一任务的多次更新只保留最新一条，删除通知只包含任务键和 `deleted=true`。

服务端生成增量后会清理已读取的事件。连接中断或合并失败时，保留当前画面并重新取全量，避免漏掉已被服务端清理的变更。

## 失败与继续

任务失败时状态为 `3`，列表、增量和详情携带 `failure_kind`，下载源返回 HTTP 错误时另带 `http_status`。客户端按类别展示提示，不直接显示或记录可能包含签名地址的 `last_error`。没有分类的历史记录展示通用提示。继续时沿用任务键，重新探测并验证资源，断点有效时只请求缺失区间。

探测、整文件请求和分片请求遇到 429、500、502、503、504 时，优先按 `Retry-After` 等待，否则从 1 秒开始退避，最长间隔 16 秒。各分片独立使用 `max_retries`，一次分片请求只计一次。401、403、404 等错误等待用户手动继续。是否保留已同步区间与是否自动重试分别判断。

`POST /tasks/files` 返回的目录项可带 `created_at`（Unix 毫秒）。文件系统不支持时省略，按创建时间排序时缺失项排在末尾。

## 下载路径和种子

App 设置管理默认下载目录，桌面端可单次覆盖。任务保存绝对目录，文件及包装目录保存相对路径。
iOS 在加载任务前将本机任务的保存目录更新为当前容器的 Documents/download。
预解析通过 `torrent_path` 接收原始文件路径。添加时验证种子，转存到
`Documents/torrent/<infohash>.torrent` 后再入库。SQLite 的 `torrent_path`
保存 `sandbox_torrent_path`、`wrapper_path` 和 `file_path`，启动时重新解析。

添加和继续将任务置为队列中。调度器统一分配 HTTP 与 BT 并发名额。磁力链接先解析元数据。调度器确认并保存实际目录后，原 libtorrent 句柄切换到该目录再下载正文。归档种子用于后续恢复，写入归档失败会记录日志，本次下载仍可继续。BT 文件无重名时直接写入下载目录，有冲突时创建包装目录。数据库中的 `wrapper_path` 为 null 时尚未分配，空字符串表示已经分配至下载目录，其他值是包装目录。恢复时复用该结果。

本机引擎只接受与配置中 `client_id` 一致的 `app_id`。其他客户端的任务可查询，不参与本机的调度和文件进度匹配。

同一客户端用磁力链接或种子文件重复添加相同 infohash 时，先校验来源和文件选择，再暂停并移除旧句柄。沿用保存目录、已有文件、历史速率和峰值，重置本轮进度、文件区间、即时速度、错误和完成时间后重新排队。普通暂停保留进度和跨文件分片，继续仅入队。调度时重新加载句柄并校验已落盘数据。

删除任务时先开启数据库事务，确认可以删除记录，再清理文件。BT 有活跃句柄时等待分片清理回执，最长 10 秒。默认保留下载文件，启用 `delete_files` 后只清理已选文件。清理成功再提交事务并发布删除事件。失败会保留任务记录供重试，已经删除的文件无法靠事务恢复。

BT 任务和原生事件共用一个 infohash。首次解析混合种子优先 v1（40 位），仅提供 v2（64 位）时沿用 v2，包括后续读取混合元数据和恢复归档。不同哈希不做跨版本去重。

BT 任务的状态流转由 Rust 管理。取得名额后进入解析中，调度器每轮检查元数据和保存目录，就绪后才下载正文。原生层只返回进度、完成和错误三种事件。BT 引擎每 500ms 向整个会话提交一次状态更新请求，并取走当前已到达的事件。迟到的事件留到下一轮。做种时通过状态更新判断累计上传量是否达到所需字节数乘以分享倍率。倍率为 0 时完成即停止，非零时达标后移除句柄，保留文件。修改分享倍率不会扫描会话，静止的种子等到下一次相关事件时才按新倍率判断是否回收。已校验进度与上次采集文件区间时的进度相差超过 0.1 个百分点时，按文件内偏移生成左闭右开的 segments，跳过填充文件，任务进度只统计所选文件。仅速率变化时更新曲线。调度器按任务合并变更，保存进度和发生变化的文件区间后通知列表更新。添加成功和收到磁力元数据时，原生层主动请求一次状态更新。有元数据即可上报进度，包括校验期间。Rust 收到进度时按需补齐空文件列表，由调度器保存。根据 libtorrent 完成状态和所需字节数判定完成，Rust 按已选文件大小填充完成区间。同批次优先处理错误。暂停和删除保持同步，用户手动重试后重新加载异常句柄。

`seed_ratio_limit` 为正整数时，完成的任务在当前会话中继续做种，不占下载名额。累计上传量达到所选文件大小的指定倍数后移除句柄。设为 0 或省略则完成后停止。当前使用移动网络且禁止流量下载时，暂停并移除本机会话内的全部 BT 句柄，包括做种任务。只有解析中和下载中的任务重新排队。受限期间停止 BT 状态轮询和 HTTP 进度采样，保留排队、暂停、删除等状态通知。允许使用移动网络时正常传输并推送进度。恢复网络或重启后都不会自动重启已完成任务的做种。

## 用日志定位问题

原生端的日志保存在 `{document_path}/application/logs/`。Flutter 的 `log_*.txt` 用设备本地时间，Rust 的 `download_engine_.*.jsonl` 用 UTC。先从 Flutter 日志复制 `ref` 的 16 位值，在引擎日志中搜索相同的 `task` 值。两端都取原始任务标识 UTF-8 字节的 SHA-256 摘要前 8 字节。同一来源在不同设备上的值相同，排查时也要核对设备和时间。

| 现象 | 先查什么 |
| --- | --- |
| 启动返回负数 | 核对 `engine_start` 之前的 `create_db_dir`、`open_database`、`load_unfinished`、`start_listener`。日志目录本身不可用时查看原生控制台 |
| 任务一直排队 | 查 `restore_tasks` 的 `remote`、`requeued` 和 `network_allowed`，再看 `apply_config` 和 `schedule_start` |
| HTTP 重试或从头开始 | 查 `http_probe`、`http_retry`、`http_range_fallback` 和 `http_restart`。结合 `http_network` 的 `stage`、`range`、`elapsed_ms` 判断请求在哪一步失败 |
| 数据写入或续传失败 | `http_write` 和 `http_sync` 对应文件写入与同步，`http_checkpoint` 和 `bt_save_progress` 对应断点保存。检查 `os_code` 或 `sqlite_code` |
| BT 解析或恢复失败 | 从 `bt_parse`、`bt_verify`、`bt_restore` 追到 `bt_load` 和 `bt_resume`。磁力元数据归档失败时，本次下载仍可能继续 |

## 工作目录和原生依赖

`document_path` 指向 App Documents 目录。数据库位于 `{document_path}/application/db/tasks.sqlite3`，日志位于 `{document_path}/application/logs`。引擎内部固定 HTTP 单任务最多同时请求 10 个分片。

BT 解析和下载依赖 libtorrent。版本由 `vcpkg.json` 中的 libtorrent override 决定。手动运行 **build torrent**，按 Cargo 目标构建 libtorrent、Boost 和 OpenSSL，发布至 `torrent-v<版本>`。升级时更新 override；若当前 vcpkg baseline 尚未收录目标版本，再更新 baseline 和构建工作流中的 vcpkg checkout。

**Build Download Engine** 从同仓库 Release 下载对应的预编译包，再编译 Rust 和 C++ 桥接层。本地也可运行 `python3 scripts/torrent-release.py fetch <Cargo 目标>` 同步依赖，Cargo 默认识别 `vcpkg_installed/<Cargo 目标>`。也可以通过 `LIBTORRENT_DIR` 和 `LIBTORRENT_DEPS_DIR` 指定其他预编译目录。
