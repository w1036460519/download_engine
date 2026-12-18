# 轻取 Rust 下载核心

首次发布时，先运行 **build torrent** 生成 `torrent-v2.1.3`，再运行 **Build Download Engine**。引擎版本取自 `VERSION`，例如 `engine-v0.1.2`。只更新引擎时可复用已有的 torrent 依赖。Cargo 生成的库名为 `download_engine`，发布时仍使用客户端约定的 `download-<平台>-<架构>` 文件名。

宿主通过 C ABI 启停本机服务，通过 HTTP 接口管理下载任务。Rust 调度器负责并发调度和 SQLite 持久化，BT 下载由 libtorrent 会话执行。

## 从哪里读代码

| 文件 | 职责 |
| --- | --- |
| [src/lib.rs](src/lib.rs) | crate 入口。用 `pub mod http` 对外开放 HTTP 引擎。 |
| [src/ffi.rs](src/ffi.rs) | 解析启动参数，启停本机服务。业务路由在 [api.rs](src/api.rs)，日志排查见 [接入说明](APP_INTEGRATION.md#用日志定位问题)。 |
| [src/service.rs](src/service.rs) | 启停、同步操作和后台线程。列表增量在 [service/events.rs](src/service/events.rs) 中管理。 |
| [src/manager.rs](src/manager.rs) | 管理任务和用户操作。[调度器](src/manager/scheduler.rs) 分配并发名额，[HTTP](src/manager/http.rs) 和 [BT](src/manager/bt.rs) 分别处理作业。 |
| [src/task.rs](src/task.rs) | 内部任务、状态和文件区间。[transfer.rs](src/transfer.rs) 负责生成 App 快照。 |
| [src/storage/mod.rs](src/storage/mod.rs) | SQLite 迁移、批量查询和任务事务。 |
| [src/torrent/mod.rs](src/torrent/mod.rs) | BT 引擎。[torrent/ffi.rs](src/torrent/ffi.rs) 定义原生接口和借用边界。 |
| [src/http/checkpoint.rs](src/http/checkpoint.rs) | 按每个请求实际写完的位置构造可恢复区间。 |
| [src/http/types.rs](src/http/types.rs) | 下载参数、探测结果、续传记录和错误类型。先看这里认识输入和输出。 |
| [src/http/mod.rs](src/http/mod.rs) | 引擎入口。管理请求名额、限速、分片调度与暂停收尾。 |
| [src/http/protocol.rs](src/http/protocol.rs) | 用 reqwest 发请求，解析和校验 Range 响应。 |
| [src/http/storage.rs](src/http/storage.rs) | 在阻塞线程里打开文件、按偏移写入和同步。 |
| [tests/http.rs](tests/http.rs) | 用本地 HTTP 服务验证顺序下载、暂停续传和文件内容。 |

`mod protocol` 声明内部子模块。`pub use types::Download` 把类型重新导出，因此调用方仍然用 `download_engine::http::Download`。`pub(super)` 表示只允许父模块访问，用来控制引擎的内部接口。

## 一次下载怎么走

1. 调度器统一分配 HTTP 和 BT 任务名额。HTTP 首次下载沿用探测响应，恢复时重新探测。独立使用 `HttpEngine::new(max_requests)` 时，请调用方自行管理任务数量。
2. 支持 Range 且有强 ETag 时，由 `ranged` 调度分片。其他情况由 `sequential` 读取完整响应。
3. `copy_body` 每读到一块就调用 `storage::write_at`。写成功后更新偏移，再检查共享限速额度。
4. 暂停时调用 `CancellationToken::cancel()`，等待下载返回。分片会等正在进行的写入结束，再同步文件并返回 `Outcome::Paused`。如果带有 `checkpoint`，下次交回同一个 URL 和目标路径即可尝试续传。

阅读时可以留意两个 Rust 写法。`Result` 表示操作成功或失败，`?` 会在失败时提前把错误交给上层。`Option` 用于文件大小、续传记录等可能缺失的值，代码通过 `Some` 和 `None` 分别处理。

## HTTP 断点与升级

服务内的分片下载每 5 秒检查一次写入进度。有新数据时先记录各请求已经写完的字节范围，再同步文件，最后由调度器将区间和强 ETag 一起写入 SQLite。调度、磁盘或数据库繁忙时可能延后。异常退出后按最近成功提交的断点重下缺失部分。暂停、正常关闭和正文网络中断会尝试补存最后一批区间。资源版本改变或改走顺序下载时，先清除旧断点并等待提交成功，再覆盖文件。顺序下载重新开始时从头请求。

直接使用 HTTP 引擎时，调用方可读取 `Outcome::Paused` 中的断点，也可用 `DownloadError::checkpoint()` 读取网络中断时的断点。服务的周期持久化只对受调度的任务生效。

首次打开旧任务库时会在事务内升级到版本 4，保留已有任务和断点，增加失败类别和 HTTP 状态码。已有的等价 URL 若发生冲突，会保留原有记录。旧版程序无法直接打开新版数据库，需回退时请使用升级前的备份。

## 本地验证

```sh
cargo check --locked
cargo test --locked
```

测试会在本机临时端口启动 HTTP 服务。它会校验落盘内容，也会检查暂停后确实从缺失区间重新发起请求。仓库保留 `Cargo.lock`，方便本机与 CI 使用同一份已解析的依赖版本。
