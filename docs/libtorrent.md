# libtorrent 依赖和内核自检

默认内核继续使用已有的 BT、HTTP 和 ED2K 驱动。启用 `libtorrent-check` 时，原生库首次执行 `engine_start` 会创建一个临时 Session，核对头文件与运行库版本、暂停状态并销毁它。自检禁用监听、DHT、LSD 和端口映射，失败时启动返回 `-1`。Flutter 的三个 FFI 入口、业务接口和内核版本保持原样。此阶段不把下载任务交给 libtorrent，不能用来评价下载速度。

## Actions

1. 手动运行 [Build libtorrent](../.github/workflows/libtorrent.yml)。默认只保留构建产物，可按平台试编。首次发布依赖时选择 `target=all` 和 `publish=true`。工作流复用[内核矩阵](../scripts/platforms.py)，将 11 个架构分成 9 份压缩包，在 macOS 和 iOS 模拟器的包内分别保留两套架构文件。
2. 发布作业检查全部包的清单，生成 `SHA256SUMS`，通过现有的草稿上传和校验流程发布 `libtorrent-v2.1.3-r1`。已发布的版本禁止覆盖。此版本独立于 `kernel-v*`，不更新内核版本或 Latest。只给发布作业仓库写权限。
3. 在 [Test Download Kernel](../.github/workflows/test.yml) 或 [Build Download Kernel](../.github/workflows/build.yml) 中勾选 `libtorrent`。每个作业只下载对应的依赖包。前者在桌面环境运行冒烟测试，后者生成原有命名的 Flutter 原生库。移动端构建时不运行 Session，要在 App 启动时验证。未发布对应依赖版本前请用下方本地流程。
4. Flutter 真机调试时保持内核 `publish=false`。在 download_app 中继续使用 `python3 scripts/fetch_native_libs.py --platform all --debug` 拉取最近一次成功的全平台内核调试构建。单平台构建请对应调整 `--platform`。

## 本地构建

需 Python 3.11.4 及以上版本、Perl、CMake、Ninja 和目标平台的 C++ 工具链。下例在 Mac 上执行，已有 SDK 时可直接从 Session 测试开始。

```sh
python3 -m venv target/lt-tools
source target/lt-tools/bin/activate
python3 -m pip install cmake==3.31.6 ninja==1.11.1.4
python3 -B scripts/build_libtorrent.py macos-universal
python3 -B scripts/fetch_libtorrent.py --platform macos --from-dir target/libtorrent-dist
cargo test --locked -p download-libtorrent-sys --features link
cargo test --locked -p download-kernel-native --lib --features libtorrent-check
LIBTORRENT_CHECK=true python3 -B scripts/build_native.py macos-universal
```

已有远程版本时，可改用 `python3 -B scripts/fetch_libtorrent.py --platform macos`。私有仓库读取 `GH_TOKEN` 或 `GITHUB_TOKEN`。脚本校验压缩包、版本、架构及必要文件后才替换 `target/libtorrent/<版本>/<平台>`。默认构建无需这些文件。

- macOS 和 iOS 沿用 Xcode 所选 SDK 的最低部署版本。iOS 真机目标为 `ios-arm64`，模拟器为 `ios-simulator-universal`，最终链接检查包含 `-lc++`。
- Android 使用 `ANDROID_NDK_LATEST_HOME` 或 `ANDROID_NDK_HOME`，从 NDK 读取最低 API，静态链接 C++ 运行库。
- Linux 在对应 CPU 的主机上用 `ziglang==0.14.1` 编译依赖，内核使用相同的 Zig 配合 `cargo-zigbuild`。最终原生库仍须通过 glibc 2.17 检查。
- Windows 使用目标架构的 Visual Studio 开发人员命令提示符、原生 Perl、NMake、CMake 和 Ninja，使用动态 CRT。

## 升级

[.libtorrent-version](../.libtorrent-version) 控制 SDK 版本。调整编译参数、Boost 或 OpenSSL 后递增 `rN`。更换源码时同步更新[下载地址与 SHA-256](../scripts/build_libtorrent.py)。当前使用 libtorrent 2.1.3、Boost 1.88.0 头文件和 OpenSSL 3.5.10 静态库。依赖包附带三份许可证，分发含这些库的应用时需随应用提供相应声明。C++ 桥接代码由 Cargo 单独编译，沿用 SDK 生成的编译宏。
