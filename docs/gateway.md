# 本机、NAS 和设备互联联调

本次修改需要配套更新 Flutter 与原生库。仓库中原有的 0.1.2 发布物不具备新入口。发布前使用本地库或同一提交的调试产物。现有版本标记和 Git 标签不变。

## 原生应用

原生端调用无参的 `engine_start()`，成功返回 0。调用 `engine_get_port()` 取得回环端口，向 `POST /api/{clientId}/engine/init` 提交启动参数。相同配置重复初始化复用同一内核，换配置需先 `engine_stop()`。客户端不重放结果未知的写操作。

管理请求使用 `application/x-protobuf`。协议源在 [engine.proto](../protocol/engine.proto)，安装 protoc 及 Dart protoc_plugin 后运行 `sh protocol/generate.sh` 更新 Dart 和 Python 测试客户端。Rust 构建使用自带 protoc。业务字段以 Record 表示，整数保持 64 位精度。种子预览和添加均在 Request.torrent 传原件，上限 16 MiB，其他字段上限 4 MiB。页面持有原件直到本次确认结束。

每个 UI 只连接本机的 `/api/{clientId}/ws`。收到 READY 后同步，收到 CHANGED 后按设备读取 changes 和 list 或 inspect。远端请求只改变 URL 中的 clientId。断线重连重新读取完整列表。

## 独立运行

在 Flutter 仓库运行 `flutter build web --release`。下面的命令从 Rust 仓库运行，默认只允许本机浏览器访问 http://127.0.0.1:8080 。使用全新数据目录，下载目录须可写，Web 默认使用 /downloads，可在编译 Flutter 时传入 `--dart-define=DOWNLOAD_PATH=/绝对路径`。

```sh
ENGINE_DATA="$PWD/target/nas-data" ENGINE_WEB="../download_app/build/web" \
cargo run --locked -p download-kernel-native --features server --bin download-engine
```

首次启动在 ENGINE_DATA/client-id 生成并保存设备标识。也可提供 ENGINE_SETTINGS 指向 JSON 设置文件，显式指定 client_id 和 document_path。UGAPP_PORT_HTTP 设置监听端口，默认 8080。ENGINE_BIND 指定监听地址，ENGINE_HOST 必须等于浏览器发送的 Host，含非默认端口。代理须保留 Host、WebSocket Upgrade 和 Range。仅支持根路径部署。绿联原生包还需在目标固件校验入口和授权目录。

Docker 从两个仓库的共同父目录构建。仅向回环地址发布，容器内以 UID 10001 运行。数据卷需允许该用户写入。示例假定浏览器与 Docker 在同一台机器。

```sh
docker build -f download_engine/Dockerfile.gateway -t download-gateway .
docker run --rm -p 127.0.0.1:8080:8080 -v engine-data:/data -v engine-files:/downloads download-gateway
```

**当前 UI 接口没有登录认证。** Host 和 Origin 检查不能阻止其他本地程序访问。请将服务保留在受控环境，跨机访问时先配置带认证和 TLS 的入口，避免公开管理端口。

## 配对和验证

两端打开设置中的设备互联，主动启用并交换配对信息。分别确认给对方的权限。端点私钥、配对授权与启用状态保存在应用数据目录的 SQLite 数据库中，未额外加密。配置接口禁止读写 internal/ 下的值。关闭互联或禁网会断开连接并保留配对。再次启用且网络策略允许时自动重连。撤销授权会删除该设备的配对。请勿向其他设备复制数据库。启用普通模式会使用 Iroh 的默认发现和中继服务，loopback_only 模式仅供本机测试。远程添加限定到对端 document_path/Downloads。媒体路由只接受任务标识和文件序号，支持 MP4 与 MP3，对每次 GET 独立处理 Range。暂无设备间持久下载。

```sh
python3 -m pip install -r scripts/requirements-smoke.txt
cargo build --locked -p download-kernel-native --all-features
python3 scripts/test_gateway_peers.py
python3 scripts/smoke_native.py target/debug/libdownload_kernel_native.dylib
```

最后一条针对 macOS。两进程测试使用临时目录和回环地址，不验证跨网络打洞、中继或 NAS 固件。
