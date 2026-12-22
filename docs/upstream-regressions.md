# 上游问题与回归测试

每批开工从[实施清单](../README.md)、[调度规则](../README.md#调度规则)、[协议范围](../README.md#已确认的产品行为)和[连接管理](../README.md#n1-连接与来源管理) 查找相关场景。三协议使用同一套检查流程。

1. 确认触发顺序、影响版本和修复范围。优先查原始 issue、合并记录、对应版本源码与发布说明。区分已合并修复、尚未证实的报告和本项目自己的取舍。
2. 对照本内核的任务、连接、限速、存储与分享边界。写清失败时不得发生的行为及恢复条件。涉及回退时同时验证允许和禁止路径。
3. 实现时加入可复现的最小测试，复用已有覆盖。涉及共享资源时检查另一任务能否继续、旧回包能否污染新任务、退出后是否仍占额度。验收时登记测试入口和范围，未验证的部分保留在对应批次。

## B3 混合种子

实现依据为 [BEP 52](https://www.bittorrent.org/beps/bep_0052.html#upgrade-path) 和 [BEP 47](https://www.bittorrent.org/beps/bep_0047.html#padding-files)。[libtorrent 2.1.3 及前序版本变更](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L1-L46) 用于定位排序、填充、复核及删除时序问题。下表只列出本项目已用本机测试验证的行为。

| 上游依据与触发条件 | 本内核的处理 | 回归入口 |
| --- | --- | --- |
| [libtorrent #9183](https://github.com/arvidn/libtorrent/pull/9183) 同名前缀的目录和文件在整条路径排序后次序不同 | [逐项比较两套布局](../src/bt/hybrid.rs)，保留文件树的组件顺序。用 `clips/a`、`clips.0`、`clips.zip` 检查顺序，拒绝换序、别名冲突和真实字节范围错位。 | [布局测试](../tests/bt/hybrid/metadata.rs) |
| [BiglyBT 对空文件及填充的修复](https://github.com/BiglySoftware/BiglyBT/commit/b60fdcd360ca8a4830fc925549beb9c8884afc71) 与 [libtorrent 对有无尾填充的处理](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/torrent_info.cpp#L1387-L1405) | 零长条目占文件索引，无哈希树。虚拟填充不占选择项。测试空文件出现在填充前后、末片显式补零和省略尾填充四种组合，核对选中路径和实际上传字节。 | [布局](../tests/bt/hybrid/metadata.rs) · [文件选择](../tests/bt/hybrid/integrity.rs) · [上传](../tests/bt/hybrid/sessions.rs) |
| [libtorrent #7358](https://github.com/arvidn/libtorrent/issues/7358) → [#7372](https://github.com/arvidn/libtorrent/pull/7372) 片层或两套哈希结果不一致 | 加载时先验证片层，提交时[同时检查两套摘要](../src/storage/managed.rs)。从 v1、v2 各自下载，只通过一种校验时都不产生可恢复、可分享记录。重启时分别破坏两种证据，只撤销受影响的片。 | [校验与恢复](../tests/bt/hybrid/integrity.rs) |
| [libtorrent #8692](https://github.com/arvidn/libtorrent/issues/8692) 及[握手处理源码](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/bt_peer_connection.cpp#L3485-L3529) 提示应核实升级条件 | [按连接协商版本](../src/bt/connect.rs)。对端标志不能替代本地已验证的 v2 元数据。测试错误地址、直接 v2 被要求降级、混合任务同时使用两版及双向传输。 | [握手与传输](../tests/bt/hybrid/sessions.rs) |
| [libtorrent #9113](https://github.com/arvidn/libtorrent/issues/9113) → [#9120](https://github.com/arvidn/libtorrent/pull/9120) 大文件块数与片数混用。[#8012](https://github.com/arvidn/libtorrent/issues/8012) 报告恢复数据膨胀，[#9373](https://github.com/arvidn/libtorrent/pull/9373) 减少片层以下的持久化数据 | 只为已验证片存证据。构造 64 GiB 逻辑文件，经 v1 写入首片 4 MiB，SQLite 中一条 `proof` 小于 1 KiB。重启经 v2 核对位图和可分享字节。未测全文件下载耗时、数据库总大小或满盘恢复。 | [大文件恢复](../tests/bt/hybrid/metadata.rs) |

额外约束由本项目选择。混合任务在加载种子前已能从任务指纹确定证据类型。测试把已保存的证据换成单版本记录，再打开任务库，确认[重新绑定种子前不会恢复分享权限](../tests/bt/hybrid/integrity.rs)。这项检查不依赖对端支持哈希请求。

## B4 连接加密和重拨

参考[会话互通测试](../tests/interop/reference.rs)、[libtorrent 握手源码](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/bt_peer_connection.cpp#L513-L693) 和 [anacrolix 的初始载荷处理](https://github.com/anacrolix/torrent/blob/master/mse/mse.go)。[版本记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L43-L137) 中 2.0.13 涉及对端混淆增强，2.1.1 涉及 RC4 优化。以下实现和测试均在自研内核内。

| 依据与触发条件 | 具体处理和验证 |
| --- | --- |
| [Transmission #6909](https://github.com/transmission/transmission/issues/6909) → [#6913](https://github.com/transmission/transmission/pull/6913) 握手后紧跟的消息可能被丢弃 | [握手边界测试](../src/bt/mse/handshake/tests.rs) 手动拼接初始载荷，覆盖长度为零、截在握手内部、刚好 68 字节及跨到首个控制帧，核对解密切换和剩余字节。[回环测试](../tests/bt/mse.rs) 一次写入握手、位图及解除阻塞消息。 |
| [Transmission #5779](https://github.com/transmission/transmission/issues/5779) 和 [#6942](https://github.com/transmission/transmission/issues/6942) 报告回退缺失或失败。旧加密状态残留是报告者推测 | [重拨管理](../src/network/direct.rs) 只携带配置，申请新连接。测试两种首选顺序、超时、断开、禁止第三次连接、拨号额度、暂停撤销和本地预算超时。收到 MSE 确认后不按明文重试。 |
| [Transmission #6879](https://github.com/transmission/transmission/issues/6879) 报告强制加密时同客户端互连失败 | 除两个 Rust 内核之外，[独立参考进程](../tests/interop/reference.rs) 对 v1 的普通、MSE 后明文和 RC4 进行两方向传输，校验文件。另测 [v2 哈希证明](../tests/bt/v2/exchange.rs) 及[混合地址和升级](../tests/bt/hybrid/sessions.rs)。不据此推断其他版本的兼容性或公网占比。 |
| [libtorrent 公钥范围检查](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/pe_crypto.cpp#L171-L189) 和[密钥流初始化](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/pe_crypto.cpp#L432-L460) | [密钥测试](../src/bt/mse/crypto.rs) 拒绝无效边界值。两个方向独立初始化并丢弃开头 1024 字节。[流测试](../src/network/direct/cipher.rs) 强制出现短写和暂不可写，取消未发送帧后逐字节核对后续输出。[回环测试](../tests/bt/mse.rs) 在 RC4 上传等待令牌时热改上限，核对分享量和实际传输量。 |
| [libtorrent #8960](https://github.com/arvidn/libtorrent/issues/8960) 报告 ARM 设备握手计算占用网络线程 | 固定精度的模幂交给[有并发上限的阻塞作业](../src/bt/mse/crypto.rs)。许可随实际作业退出释放，入站公钥先做范围检查。本机已验证握手和暂停，长时间高并发 CPU 及内存测量留给 T2。 |

## B5.1 磁力和元数据

依据 [BEP 9](https://www.bittorrent.org/beps/bep_0009.html)、[BEP 10](https://www.bittorrent.org/beps/bep_0010.html)、[BEP 52](https://www.bittorrent.org/beps/bep_0052.html) 和 [BEP 27](https://www.bittorrent.org/beps/bep_0027.html)。下列 issue 用于确定本地回归场景，报告和讨论不等同于已确认的上游缺陷。

| 依据 | 本地处理及验证 |
| --- | --- |
| [libtorrent 2.1.3 磁力解析](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/magnet_uri.cpp#L352-L440) 与 [2.0.14 重名修复记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L113-L126) | [地址测试](../tests/bt/magnet.rs) 检查 Base32、完整多重哈希、重复及冲突参数、不同地址的任务隔离。展示名不作为路径。复用[种子路径校验](../tests/bt/metadata.rs)和显式文件授权。 |
| [libtorrent #7439](https://github.com/arvidn/libtorrent/issues/7439) 文件编号讨论、[#9293](https://github.com/arvidn/libtorrent/issues/9293) 混合空文件报告及 [BEP 53 草案](https://www.bittorrent.org/beps/bep_0053.html) | [混合磁力](../tests/bt/hybrid/sessions.rs) 分别只提供 v1、只提供 v2 和同时提供双标识。按真实文件顺序保留空文件位置，不给对齐空隙分配选择编号。验证本地行为，未复现上游客户端完整操作。 |
| [libtorrent 扩展实现](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_metadata.cpp#L165-L196)、[长度检查](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_metadata.cpp#L508-L528) 和 [#9351](https://github.com/arvidn/libtorrent/issues/9351) 拒绝后重试报告 | [逐帧回归](../tests/bt/magnet/wire.rs) 覆盖收发编号不同、重映射、停用、乱序、尺寸变化、超长与拒绝。显式拒绝结束当前获取，不在该连接循环请求。后续调度另测跨连接退避。 |
| [Transmission #9151](https://github.com/transmission/transmission/issues/9151) 报告修改 Tracker 后发送旧偏移处的内容 | [存储原始字典](../src/bt/meta.rs)，不缓存外层偏移。[双内核互传](../tests/bt/magnet.rs) 分别使用两个不同长度的 Tracker，释放原始种子缓冲后取回的最小种子逐字节一致，外层访问参数未进入响应。 |
| [libtorrent #6395](https://github.com/arvidn/libtorrent/issues/6395) 讨论磁力与片层，[#8692](https://github.com/arvidn/libtorrent/issues/8692) 提示检查升级条件 | [同端重连与分组证明](../tests/bt/magnet/wire.rs) 验证仅有 v1 时先核对完整摘要和混合布局，再向同一端点请求 v2 片层。513 片分两组，篡改证明、错答或拒绝均不发布。纯 v2 即使寻址前缀相同，完整哈希不同也拒绝。私有标志终止手工获取。 |
| [libtorrent #9377](https://github.com/arvidn/libtorrent/issues/9377) 报告未选文件与哈希树内存开销 | [片层计划](../src/bt/magnet/layers.rs) 先检查逻辑片总数和重建种子上限，重复根只取一次，不创建全部叶层。当前仍需获取所有多片文件的片层。每引擎两份获取许可，[并发测试](../tests/bt/magnet/wire.rs) 覆盖超额、暂停、删除、绑定时收尾和许可再用。内存峰值与大文件压力测试留给 T2。 |

[独立参考进程](../tests/interop/reference.rs) 分别用 v1 和纯 v2 验证加密获取、重连和正文。v2 的末尾虚拟对齐不产生真实上传，参考端以 [size_on_disk()](../tests/interop/libtorrent.cpp) 作为真实文件字节目标。[纯 v2 回环](../tests/bt/v2/exchange.rs) 另验下载后分享及恢复。尚未进行公网发现或独立混合磁力互通。

## B5.2 Tracker

按 [BEP 3](https://www.bittorrent.org/beps/bep_0003.html)、[BEP 7](https://www.bittorrent.org/beps/bep_0007.html)、[BEP 12](https://www.bittorrent.org/beps/bep_0012.html)、[BEP 15](https://www.bittorrent.org/beps/bep_0015.html)、[BEP 23](https://www.bittorrent.org/beps/bep_0023.html)、[BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 和 [BEP 41](https://www.bittorrent.org/beps/bep_0041.html) 核对报文、分组、事件和私有来源。下表区分上游修复与本地选择。

| 依据 | 本地处理与测试 |
| --- | --- |
| [libtorrent #6948](https://github.com/arvidn/libtorrent/issues/6948) 报告会话暂停跨过重询期限后停更。[已合并修复 #7105](https://github.com/arvidn/libtorrent/pull/7105) 调整恢复时发现开关顺序并增补仿真测试。[2.0.14 变更记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L113-L126) 也记录了相关修复 | [Session::next](../src/bt/tracker/session.rs) 每次唤醒先取控制器快照，再判断到期和待发事件。[重询测试](../tests/bt/tracker.rs) 跨过两次期限后恢复全局，单任务仍暂停。恢复该任务后只发一次，保留站点 ID。另测正在等响应时暂停协议、恢复和删除。 |
| [libtorrent 2.1.3 变更记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L20-L30) 记录无效 Tracker 列表造成的 CPU 问题。[2.0.15 变更记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L102-L111) 涉及域名解析泄露 | [外层列表与普通地址解析](../src/bt/tracker/wire.rs) 限制分组、名称、候选和响应大小，普通列表不按返回的主机名查 DNS。[回环测试](../tests/bt/tracker.rs) 检查强制代理、拒绝固定 IP、失败退避、单次拨号窗口下的备用站点和 5 个任务共享 2 份拨号许可。无公网解析泄露测量。 |
| [libtorrent HTTP 通告参数](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/http_tracker_connection.cpp#L117-L165) 和[响应解析](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/http_tracker_connection.cpp#L529-L682) | [协议回归](../tests/bt/tracker/wire.rs) 验证证书链、分块响应、普通和紧凑地址、IPv6、重复键、尾随字节及访问参数冲突。跳转一律拒绝。Tracker ID 仅回送原站点，错误不带响应文本。 |
| [libtorrent UDP 事务处理](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/udp_tracker_connection.cpp#L360-L448) 和[通告响应](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/udp_tracker_connection.cpp#L562-L615) | [UDP 回环](../tests/bt/tracker/wire.rs) 注入错误事务号、丢弃响应、推进时钟跨过连接 ID 有效期。核对重传内容、更新后的 ID、路径和查询参数、控制消息次数及 v2 寻址截断。 |
| [BEP 27 的独占来源要求](https://www.bittorrent.org/beps/bep_0027.html) 与 [BEP 52 的双版本寻址](https://www.bittorrent.org/beps/bep_0052.html) | [私有切换测试](../tests/bt/tracker.rs) 保持真实 Peer 连接，主站失败后检查旧连接关闭、候选失效、站点凭据隔离和后续只重询备用站点。通用接口不能靠自行标注私有取得授权。公开混合任务分别通告两个摘要，私有任务拒绝第二个会话。 |
| [BEP 3 的未完成量与完成事件](https://www.bittorrent.org/beps/bep_0003.html) | [部分文件选择](../tests/bt/tracker.rs) 中初始 7 个真实字节加 1 个填充字节，只取 3 个字节后仍报告剩余 4 字节，不发整种完成。[纯 btmh 流程](../tests/bt/v2/exchange.rs) 通过 Tracker 找到来源、MSE 获取元数据及片层、保留会话绑定、重连下载、完成并按配置停止。 |

本批使用自建回环 Tracker 和两个独立内核实例。未验证独立公网 Tracker、IPv6 UDP 实网或跨平台压力。暂停时本地先撤销，若需通知 Tracker，调用方须在暂停或删除前主动停止会话。

## B5.3 IPv4 DHT

按 [BEP 5](https://www.bittorrent.org/beps/bep_0005.html) 核对 KRPC、路由和发布，按 [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 限制私有来源，按 [BEP 52](https://www.bittorrent.org/beps/bep_0052.html) 区分截短寻址与完整身份。沿用 [BEP 32](https://www.bittorrent.org/beps/bep_0032.html) 的 1024 字节报文边界，识别 [BEP 43](https://www.bittorrent.org/beps/bep_0043.html) 的只读查询。以下 issue 用于提取故障场景，修复状态以版本记录和对应源码为准。

| 依据 | 本地处理与测试 |
| --- | --- |
| [libtorrent #9130](https://github.com/arvidn/libtorrent/issues/9130) 涉及重复计入超时。[2.0.16 更新记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L94-L104)和[查找实现](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/kademlia/traversal_algorithm.cpp#L340-L353)区分短超时与最终失败 | [事务](../src/bt/dht/rpc.rs)成功发送后才计时，只对已知节点记一次最终超时。接收循环被本地控制队列阻塞时放弃惩罚。[独立报文测试](../tests/bt/dht/wire.rs)验证连续两次本地限速导致的超时仍保留路由。[路由测试](../src/bt/dht/tests.rs)验证两次实际失败才淘汰，中间成功会清零。 |
| [#7789](https://github.com/arvidn/libtorrent/issues/7789)、[#6992](https://github.com/arvidn/libtorrent/issues/6992) 涉及地址筛选及无效路由。[IP 过滤更新](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L49-L55)和[事务匹配](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/kademlia/rpc_manager.cpp#L234-L252)提供检查位置 | [查找](../src/bt/dht/search.rs)先排除自身、无效地址和被拒绝的转介，发包时再次检查。事务需匹配原地址、随机事务号及已知 ID。候选通过直接应答后才进入[路由表](../src/bt/dht/routing.rs)。[回环报文](../tests/bt/dht/wire.rs)注入错误端口、事务号、自身 ID、错误应答身份及被拒绝的转介，检查实际拨号次数和存活地址。 |
| [#9131](https://github.com/arvidn/libtorrent/issues/9131) 涉及空路由表状态。[路由桶分裂](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/kademlia/routing_table.cpp#L880-L910)仅拆分本地一侧的满桶 | [路由和时钟测试](../src/bt/dht/tests.rs)检查空表、远端满桶、近端分裂、陈旧地址不外发及刷新目标所属区间。仅导出近期直接验证过的地址作为引导提示。[三节点测试](../tests/bt/dht.rs)从单一引导节点经转介找到来源。 |
| [令牌校验](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/kademlia/node.cpp#L150-L199)、[2.1.3 对 IPv6 前缀泛滥的处理](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L20-L30)及[存储配额](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/kademlia/dht_storage.cpp#L65-L89)。[#9133](https://github.com/arvidn/libtorrent/issues/9133) 涉及抽样偏差 | [登记表](../src/bt/dht/store.rs)采用本机密钥和 HMAC-SHA256，绑定来源 IP、目标及时间窗。本批对 IPv4 /24 设单独上限，从随机起点返回有界子集。[容量测试](../src/bt/dht/tests.rs)覆盖网段、目标总数、过期和重新登记。[报文测试](../tests/bt/dht/wire.rs)验证跨目标、过期令牌和 implied_port。未测大规模种群抽样分布。 |
| 暂停、换网、删除和分享策略与 DHT 发布并发是本地管理风险 | [会话](../src/bt/dht/session.rs)在分享获准后登记发布意图并二次核对状态，[网络许可](../src/network/discovery.rs)在写入时核对撤销和暂停版本。[回环测试](../tests/bt/dht.rs)覆盖单任务暂停跨协议恢复、在途删除、换网释放端口、只下载第一片即发布和私有任务拒绝。[控制队列测试](../tests/bt/dht/wire.rs)耗尽上传预算再停止分享，补足令牌后检查没有迟到的发布。 |

[v1](../tests/bt/dht.rs) 和[纯 btmh](../tests/bt/v2/exchange.rs) 均从本机 DHT 取得对端，经 MSE 获取元数据并重连完成下载。另用[独立参考进程](../tests/interop/reference.rs)复测两条路径，每次从无引导表、无种子的 [libtorrent 2.1.3 节点](../tests/interop/libtorrent.cpp)开始。参考进程负责签发令牌、存储发布和返回地址，文件传输双方均为新内核。尚未验收 IPv6 DHT、公网引导和长时间路由维护。

## B5.4 标准 PEX

按 [BEP 10](https://www.bittorrent.org/beps/bep_0010.html) 核对方向独立的编号及增量握手，按 [BEP 11](https://www.bittorrent.org/beps/bep_0011.html) 核对地址格式、存活条件、增删配对、批次与频率。按 [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 禁止私有资源使用 PEX。本批只转发在线邻居，未采用可选的近期断开地址补充机制。

| 依据 | 本地处理与测试 |
| --- | --- |
| [libtorrent #6225](https://github.com/arvidn/libtorrent/issues/6225) 报告第三方做种标志影响对端判断。[1.2.14 更新记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L435-L443)记录了改进。[接收代码](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L301-L334)会清除内部版本标志 | [编解码](../src/bt/pex/wire.rs)核对每条地址对应一个可选标志字节。候选只携带来源授权和当前连接所属寻址版本。[独立报文](../tests/bt/pex.rs)传入所有标志均置位的地址，验证不会新增可分享内容或占用正文名额。[混合任务](../tests/bt/pex/forward.rs)分别检查 v1 与升级至 v2 的连接，不因声明能力而跨版本转发。 |
| [#8059](https://github.com/arvidn/libtorrent/issues/8059) 提议单独筛选可公开的地址。这是功能请求。[上游源地址处理](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L43-L52)及[初始列表](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L497-L546)区分入站监听端口和源端口 | [Settings](../src/bt/pex/mod.rs)分开提供接收、拨号策略和按收件人检查的转发策略。公网连接不能引荐或获取本机和私网地址。[转发测试](../tests/bt/pex/forward.rs)验证握手中未提供监听端口的入站连接不外发，收到端口后使用声明值。[地址测试](../src/bt/pex/tests.rs)覆盖 IPv4、IPv6、映射地址与保留地址。 |
| [#5863](https://github.com/arvidn/libtorrent/issues/5863) 报告特定平台的 PEX 测试连接数异常，报告者怀疑涉及自连接，未确认根因。[上游私有任务检查](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L604-L613) | [邻居表](../src/bt/pex/book.rs)排除接收方自身和同一 Peer ID，不转发未直接握手的候选。仅对绑定公开元数据的任务开放。[三节点测试](../tests/bt/pex/exchange.rs)检查真实来源地址、独立握手和最终文件，中间节点禁止下载正文。不能依赖一秒滑动窗口内的拨号数推断整个交换过程。 |
| [上游限频和接收窗口](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L244-L279)、[发送时机](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/ut_pex.cpp#L402-L430)和[独立任务开关](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L601-L610) | [会话](../src/bt/pex/channel.rs)按收件人记录成功发送的快照，等待限速时可撤销，实际发送前重新检查。[时序测试](../tests/bt/pex/forward.rs)验证关闭再开启不重置发送间隔、两端停用都撤销排队批次、单个来源不能占满候选表。[多来源测试](../tests/bt/pex.rs)验证最后一个引荐方退出才撤销握手，并保护已独立建立的连接。 |

在 macOS arm64 使用[独立 libtorrent 2.1.3 进程](../tests/interop/libtorrent.cpp)验证 [v1 双向交换](../tests/interop/reference.rs)。一个场景由参考端经 PEX 找到 Rust 做种端并用 MSE 下载文件，另一个场景由 Rust 接收参考端通告并验证断开后的候选清理。仅监听回环地址，无公共引导和外部 Tracker。纯 v2 完整下载由 Rust 三节点验证。独立客户端的 v2 PEX、IPv6 实际传输及大规模变化尚待验收。

### B5.4.1 BEP 55 会合与 PEX 引荐

[协议报文](https://www.bittorrent.org/beps/bep_0055.html)和 [libtorrent 2.1.3 的发送代码](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/bt_peer_connection.cpp#L1588-L1625)存在长度差异。本地发送标准格式，接收端只为非错误消息额外接受省略零码的完整短帧。错误报文必须给出非零错误码。见[报文边界测试](../src/bt/pex/punch/wire.rs)。

| 实际触发的问题 | 验收方法 |
| --- | --- |
| Tracker 先返回大量候选，后到的 PEX 引荐长时间排在队尾 | [单个空闲名额](../tests/bt/runtime/pex_priority.rs)先服务到期的新引荐，下一次仍给普通候选机会。重复地址不重置已发生的失败退避。 |
| 在直连失败、等待 B 答复时暂停，恢复后可能立即重拨 | [暂停并回放迟到响应](../tests/bt/runtime/holepunch.rs)，确认未因暂停丢失已发生的直连失败，未授权的地址收不到 SYN。 |
| 两端同时发送 SYN，或先收到 STATE 后才收到对方的 SYN | [传输回归](../src/network/utp/punch/tests.rs)检查双方只保留一条通道、编号回绕、非授权源和取消回收。另用独立 libtorrent 进程交换带 MSE 的 49,191 字节样本，正常与乱序场景均双向核对内容。 |
| 双方同时结束，正文已经确认，空 FIN 的确认仍可能丢失 | [交叉关闭回归](../src/network/utp/punch/tests.rs)核对有序 FIN、正文确认与末次 ACK 重放。曾在 28 轮互通里出现 2 次收尾超时，修复后 28 轮通过。 |
| B 也可能持有数据，使任务完成不能证明 A 通过 C 获得正文 | [三个独立内核](../tests/bt/runtime/three_peers.rs)确认 A 与 C 完成握手后先让 B 离线，最后才让 C 从样本端读取数据。分别验证 TCP 直连和 BEP 55 协调的 µTP。 |
| 等待 B 期间其他任务用完本秒拨号额度，CONNECT 到达后立即被本机拒绝 | [拨号准入测试](../tests/bt/runtime/holepunch.rs)让两次普通拨号恰好用完每秒两个名额。仅对尚未进入驱动的会合等待至多 1.1 秒，重查同一通道的限制。限时内禁网不得发送 SYN。 |
| B 回复前后其他 Tracker、DHT 和直连争用拨号名额 | [会合登记](../src/bt/pex/punch.rs)到[驱动取得拨号许可](../src/bt/connect.rs)期间，[发现请求](../src/network/discovery.rs)和[普通 Peer](../src/runtime/bittorrent/peers.rs)扣除同任务当前等待数。无固定配额，其他任务仍可使用空位。真实验收须按轮次核对 CONNECT 后有无 SYN，容量不足单列。 |
| 已绑定任务删除时按暂停处理，保存 Tracker 断点返回 Conflict、Missing | [暂停刷新](../src/runtime/bittorrent/driver.rs)先确认任务仍存在且未处于删除流程。只有核实删除后才能忽略对应回执，普通写入错误仍可见。 |
| 多个同地址客户端声明相同监听端口，或在排队后撤回端口 | [B 的端点处理](../src/bt/pex/punch/relay.rs)优先采用 µTP 实际映射，拒绝相同可信度的歧义。用[真实套接字](../tests/bt/runtime/holepunch_relay.rs)验证撤销两侧排队中的 CONNECT，端口更新后允许新的请求。已交给操作系统的帧无法收回。 |
| 重复 STATE 抢先确定连接方向，或旧方向 RESET 先于合法 SYN | [交叉拨号回归](../src/network/utp/punch/tests.rs)固定一次 100 毫秒仲裁窗口。先到的重复控制包不能延长等待，普通单向拨号不经过此逻辑。 |
| A 和 C 都握手成功，C 从下载切换到做种时失去上传连接 | [独立 libtorrent 充当 B](../tests/bt/runtime/libtorrent_broker.rs)，先断开 B 再交付内容。只剩一个流名额时由控制器重新授权上传，[复测控制帧排队与禁分享](../tests/bt/runtime/peer_lifecycle.rs)。[多个会话同时提交完成](../tests/bt/metadata.rs)时，仅在同一任务已完成后接受过期回执。 |

[libtorrent #5981](https://github.com/arvidn/libtorrent/issues/5981#issuecomment-779777975)与 [anacrolix #857](https://github.com/anacrolix/torrent/issues/857#issuecomment-1676281443)提示，发现地址和有共同在线引荐方是两个条件。结合 [BEP 11](https://www.bittorrent.org/beps/bep_0011.html) 与 [libtorrent 的应答代码](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/bt_peer_connection.cpp#L1457-L1625)，应记录 B 的连接类型，不能假设它看到的 TCP 源端口就是 A 的 UDP 映射。返回 2 也可能代替非法端点错误，单凭这个码不能推断 NAT 类型。

[libtorrent #6331](https://github.com/arvidn/libtorrent/issues/6331#issuecomment-885966150)建议对照三端日志和网络拓扑。[Transmission #3705](https://github.com/transmission/transmission/issues/3705)包含不同网络和角色的实测讨论。[anacrolix 更新记录](https://github.com/anacrolix/torrent/blob/master/CHANGELOG.md)也区分打洞阶段。本内核分别记录请求写出、应答、SYN、身份握手、同连接交付首个有效片。回环中直连失败由测试条件保证，不能推断公网 NAT 成功率。

## B5.5 µTP 双向传输

按 [BEP 29](https://www.bittorrent.org/beps/bep_0029.html) 实现 v1 包头、双向连接编号、选择确认和窗口。协议中的示意图容易让人误把纯 STATE 当成消耗序号的包。[libtorrent 2.1.3 的序号检查](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/utp_stream.cpp#L2617-L2628)和[接入逻辑](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/utp_stream.cpp#L2879-L2944)使用下一数据包的序号。已用[独立进程](../tests/interop/libtorrent.cpp)禁用 TCP，强制双向 MSE/RC4，核对两端 v1 文件内容。

| 上游依据 | 内核处理及回归 |
| --- | --- |
| [libtorrent #7068](https://github.com/arvidn/libtorrent/issues/7068) 报告选择确认的实际长度可能不是 4 字节的倍数 | [编码器](../src/network/utp/wire.rs)发送 4 或 8 字节，接收时兼容非空短掩码，按低位优先提取本窗口内的位。[逐包测试](../src/network/utp/tests.rs)覆盖未知扩展、重复掩码、截断、超长链和跨零序号。 |
| [等待可写时关闭引起停滞](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L30-L34) | [流状态](../src/network/utp/stream.rs)在异常退出时同时唤醒读写端。手工 UDP 对端通告零窗口，收到单字节探测后暂停任务，验证拨号和令牌退出，后续没有继续发包。 |
| [传输停滞及过早重传](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L246-L255) | [发送窗口](../src/network/utp/flow.rs)从成功发包开始计时，重传不用于估算往返时间。同一轮快速重传只降低一次窗口。虚拟时钟验证超时退避、拥塞退让和时间戳回绕。真实回环中丢弃首个大数据包、重复投递后续包，两端正文用量和分享量各等于文件长度。 |
| [连接关闭时正文受损](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L192-L198)及[重复、乱序 FIN](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/utp_stream.cpp#L2826-L2868) | [接收窗口](../src/network/utp/flow.rs)在缺口补全后才交付 EOF。[关闭逻辑](../src/network/utp/driver.rs)等待已获许可的末帧。终止确认丢失时，[端口](../src/network/utp/send.rs)在短期内只对匹配的 FIN 重发确认。 |

[本机故障注入](../tests/bt/utp.rs)另复现并修正了两个独立问题。丢弃首个 FIN 和最终 ACK 曾使发起关闭的一端超时。配置三倍分享并连续上传三份文件时，达到目标的做种端可能先退出，导致下载端最后一条 HAVE 收不到确认。回归测试分别检查重传后双方正常结束、三份文件逐字节相等和分享量恰好达标。

使用三个 Rust 实例从纯 `btmh` 经 DHT、µTP 和 MSE 取回完整身份、片层与正文，再保留原连接并给第三个实例供源。[独立纯 v2 互通](../tests/interop/reference.rs)使用两个仅启用 µTP 和强制 MSE 的 libtorrent 进程。Rust 从第一个进程下载完整文件，再在同一端口接收第二个进程的请求。核对 Rust 下载内容、第二个进程下载内容和实际上传计数。公网高延迟、持续拥塞、跨平台和长期资源用量留给 T2。该组用例直接连接，BEP 55 另见 B5.4.1。

## B5.6 联合发现和授权撤销

[联合发现](../src/bt/discovery/session.rs)复用单来源会话的实际查询和授权。不会在跨任务或跨寻址版本时用地址推断身份。以下条目区分上游实际修复、功能建议和内核本地复现。

| 依据 | 处理与验证 |
| --- | --- |
| [libtorrent 2.1.3 对已有地址合并来源](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/peer_list.cpp#L1090-L1103) 和 [按任务控制发现机制](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/torrent.cpp#L1024-L1042) | [Peer](../src/bt/discovery.rs) 为每个来源保留独立的有效期、地址策略、会话撤销信号与可选的引荐信号。列表达到上限仍收集已入选地址的授权。多个快照只准一次拨号，撤销最后一个来源才关闭相关连接。 |
| [BEP 11](https://www.bittorrent.org/beps/bep_0011.html) 的引荐增删和 [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 的私有来源限制 | [联合回归](../tests/bt/discovery.rs) 分别在握手前、握手后撤销引荐，并检查 Tracker 和 PEX 任一先关闭都不误断另一方的连接。私有任务拒绝 DHT 和 PEX，关闭并重建 Tracker 后旧候选仍无效。[私有故障切换](../tests/bt/tracker.rs) 检查旧连接和站点标识。 |
| [libtorrent #8511](https://github.com/arvidn/libtorrent/issues/8511) 提出混合种子寻址偏好，属于功能建议 | [混合磁力测试](../tests/bt/discovery/metadata.rs) 让同一 IP 和端口经 v1、v2 分别出现，单独关闭 v1 后仍可选择 v2。没有依据提案推断当前使用率或自动改变握手顺序。 |
| [暂停恢复后 Tracker 停滞的修复](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L246-L255) 和 [libtorrent #4412](https://github.com/arvidn/libtorrent/issues/4412) 中的 VPN 重连问题。[PR #6338](https://github.com/arvidn/libtorrent/pull/6338) 修复 macOS 网络恢复时 DHT 未重启的一种情况 | 逐任务暂停与协议暂停叠加后仅恢复用户明确允许的任务。换网后淘汰旧候选，Tracker 从新的 started 开始，不携带原 tracker ID。应用负责通知内核网络变化并重新绑定 DHT 和 µTP。实际 VPN 切换和系统通知留给 T2。 |

**本机复现**　仅关闭 P2P 时需要保留 HTTP 连接，因此公共网络版本保持不变。初次实现中，重新启用 P2P 后旧 Tracker 授权仍可见。现在[网络管理器](../src/network/discovery.rs)单独撤销 BT 授权，Tracker、PEX 和端口都不能通过重新启用恢复旧授权。[开关测试](../tests/bt/discovery.rs)检查旧候选不可拨号、Tracker 重新通告及 HTTP 版本不变。[网络竞争测试](../tests/network/races.rs)另外验证 HTTP 通道仍有效。

**本机联合验收**　[纯 v2 磁力](../tests/bt/discovery/metadata.rs)在绑定时同时保留 Tracker 和 DHT 的有效候选。加入 PEX 后，一个地址对应三条来源。先关闭 PEX，再分别关闭 Tracker 或 DHT，剩余来源均可完成 µTP 加密下载。保留 Tracker 时确认完成事件沿用原站点标识。独立客户端、外网和持续运行的验收边界同 T2。

## E2.1 ED2K Server 连接

对照 [eMule 0.72a 操作码](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L159-L185)、[eMule 的 ID 回复解析](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/ServerSocket.cpp#L252-L334)、[aMule 3.2.0 登录字段](https://github.com/amule-org/amule/blob/3.2.0/src/ServerConnect.cpp#L267-L339)和 [ed2k-server 的应答顺序](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/src/server/login.rs#L302-L358)。[本内核的登录](../src/ed2k/server/wire.rs)使用传统数字标签，声明 zlib、Unicode、大文件和配置的 Peer 能力。暂不声明备用端口或扩展打洞能力。

| 上游依据与触发条件 | 内核约束和回归入口 |
| --- | --- |
| [aMule #2908](https://github.com/amule-org/amule/issues/2908) → [已合并修复 #2909](https://github.com/amule-org/amule/pull/2909)。[3.2.0 代码](https://github.com/amule-org/amule/blob/3.2.0/src/ServerSocket.cpp#L220-L225) 拒绝小于三字节的欢迎语，逐行发送时空行恰好只有两字节长度字段。 | [空行与分帧测试](../tests/ed2k/server.rs)在分配 ID 前后都发送空行，连接保持在线。声明长度超出实际数据、状态字段截断、zlib 尾随数据和过量解压均终止连接。 |
| [aMule #1841](https://github.com/amule-org/amule/issues/1841) → [修复 #1864](https://github.com/amule-org/amule/pull/1864)，已列入 [3.2.0 发布记录](https://github.com/amule-org/amule/releases/tag/3.2.0)。已连接的服务器可能下发额外列表、主机名和回调目标。 | [候选隔离测试](../tests/ed2k/server.rs)构造真实的第三个回环端口，无论列表、回调、动态名称或扩展端口都不能带来额外拨号。[重拨测试](../tests/ed2k/server/timing.rs)撤销先前批准的地址后检查策略会再次执行。后续回调须单独授权。 |
| [aMule 零 ID 分支](https://github.com/amule-org/amule/blob/3.2.0/src/ServerSocket.cpp#L425-L450)记录了登录响应未分配 ID 时连接一直等到超时的故障。[保活实现](https://github.com/amule-org/amule/blob/3.2.0/src/ServerConnect.cpp#L766-L789)在连接空闲时发送空文件列表。 | 零 ID 立即断开并尝试下一个合规地址。登录总截止时间不因欢迎语续期。[虚拟时钟测试](../tests/ed2k/server/timing.rs)验证保活受收包活动推迟，空列表无需应答，半包独立超时。 |
| [amule-project #906](https://github.com/amule-project/amule/pull/906)描述丢失断线通知导致状态未更新。其与[较早的搜索失效报告 #393](https://github.com/amule-project/amule/issues/393)的因果关系尚未证实。 | 使用真实 TCP 关闭验证在线状态退出、物理名额归还和按地址退避。连续短连接不重置惩罚。这里只复现断线序列，未验证搜索问题。 |

**共享资源复核**　[管理测试](../tests/ed2k/server/management.rs)覆盖回调预留、IPv4 映射地址、并发拨号缩容、登录控制预算不足与热改、排队取消、启动恢复以及离线、代理和 P2P 策略撤销。Server 驱动不持有任务或引擎句柄。单任务暂停、停止分享或删除不关闭其他任务可用的共享连接。

## E2.2 ED2K Server 查源与发布

本批对照 [aMule 3.2.0 发布说明](https://github.com/amule-org/amule/releases/tag/3.2.0)、[eMule 0.72a 的请求和回复格式](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L159-L188)及 [ed2k-server 的来源编码](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/src/server/get_sources.rs#L298-L409)。基础测试使用已登录服务器的明文 TCP。混淆连接沿用同一调度，见 [E2.7.2](#e272-ed2k-server-混淆与扩展查源)。下列协议频率来自兼容性取舍，数据流量仍由同一限速器按需分配。

| 上游依据与故障 | 本项目实现和验证 |
| --- | --- |
| [aMule #2110](https://github.com/amule-org/amule/pull/2110)记录了整批请求后的固定等待会阻塞新增任务，一次请求过多又会遭到旧服务器静默丢弃。[请求队列](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadQueue.cpp#L1126-L1237)按文件消耗额度。 | [写循环](../src/ed2k/server/exchange.rs)在消息实际提交后消耗一个文件名额，最多积累五次，每 20 秒恢复一次。按到期时间选择可用请求，重连同 IP 保留历史。[虚拟时钟](../tests/ed2k/server/discovery.rs)覆盖首批、第六个文件、重登和 800 秒重询。 |
| [aMule #2064](https://github.com/amule-org/amule/pull/2064) 与 [#2079](https://github.com/amule-org/amule/pull/2079)分别涉及 UDP 全局查源延迟和重复扫描暂停任务。 | TCP 路径借鉴任务变化唤醒和独立预算。单片提交后通过[任务索引](../src/ed2k/server/catalog.rs)只复核所属文件。暂停、删除、停止分享或达标时由控制器同步撤权。此处没有验证 UDP 路径。 |
| [aMule 共享列表](https://github.com/amule-org/amule/blob/3.2.0/src/SharedFileList.cpp#L1610-L1655)记录了过滤旧服务器不支持的大文件后，包头数量仍包括被过滤条目的错误。[文件标签与状态](https://github.com/amule-org/amule/blob/3.2.0/src/KnownFile.cpp#L1190-L1265)区分部分和完整文件。 | [混合文件测试](../tests/ed2k/server/publishing.rs)实际写入并校验 4 GiB 以后的尾片。旧服务器只收到一条小文件记录，能力升级后收到正确的部分标记及高低长度标签。计数按实际编码结果填写。 |
| [ed2k-server 的传统发布间隔和加速扩展](https://github.com/andrey23127/ed2k-server)与 [aMule #1715](https://github.com/amule-org/amule/pull/1715)说明加速需要额外协商。 | 保留传统每分钟至多一批、每批最多 200 条的上限，不声明加速扩展。发送完成才登记本地发布标记。收到在线拒绝时只回退最近命令的状态，保留冷却时间。空文件列表仅保活。 |
| [服务端 High ID、Low ID 区分](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/src/server/get_sources.rs#L593-L604)和[客户端哈希匹配](https://github.com/amule-org/amule/blob/3.2.0/src/ServerSocket.cpp#L523-L546)。 | [查源回环](../tests/ed2k/server/discovery.rs)验证同哈希去重、Low ID 不直拨、地址二次授权、从来源下载到文件发布、空回复、未请求的半包、暂停后迟到回复、移除后新建及跨连接候选失效。 |

**本机额外验证**　[发布测试](../tests/ed2k/server/publishing.rs)在控制预算排队期间接收服务器状态并停止分享，确认没有发出文件信息。真实 Peer 上传累计达到配置的三倍后清除本任务发布标记，保留共享 Server 连接。

**边界**　来源回复按文件哈希关联，没有请求号。同一连接上撤权后，新查询最多等待旧请求的 30 秒响应窗口。旧窗口结束后才完整到达且与新查询重叠的同哈希回复，线格式无法唯一归属。服务端也不提供单文件撤回确认。跨客户端、公网服务器实际保留时长与负载表现留给 T2。

## E2.3.1 Kad2 节点与路由

本批以 [aMule 3.2.0 发布记录](https://github.com/amule-org/amule/releases/tag/3.2.0)和对应标签下的 [Kad2 UDP 实现](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/net/KademliaUDPListener.cpp#L530-L597)为基线，另行核对下表的故障报告与修复讨论。各 PR 的行为按对应代码或讨论描述，不能据此推断所有发布版都已采用。测试使用本机回环和独立构造的字节序列。

| 上游依据与故障 | 本项目实现和验证 |
| --- | --- |
| [aMule #1711](https://github.com/amule-org/amule/pull/1711) 记录引导 API 混用两种 IPv4 整数表示导致发往反向地址。[ID 读写](https://github.com/amule-org/amule/blob/3.2.0/src/SafeFile.cpp#L159-L168)也有专用字节序。 | API 统一传入 IPv4 套接字地址。报文中的 IPv4 按网络序数值写小端，ID 按原顺序分四个小端 32 位字。[独立拼包](../tests/ed2k/kad.rs)验证转介和回包的实际端点、非对称 ID 和 TCP 端口。 |
| [aMule #2054](https://github.com/amule-org/amule/pull/2054) 要求接纳响应者前校验整份清单。[压缩接收路径](https://github.com/amule-org/amule/blob/3.2.0/src/ClientUDPSocket.cpp#L435-L451)保留前两个字节。 | [解码和单测](../src/ed2k/kad/wire.rs)先检查数量上限与剩余长度是否恰好匹配每项 25 字节，再解码整表。数据报和展开结果均限 1024 字节，拒绝压缩流截断、尾随数据、越界展开、无效操作码和不完整标签。 |
| [eMule 请求类型](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L634-L638)、[明文地址验证](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/kademlia/net/KademliaUDPListener.cpp#L1955-L1969)、[aMule 回包数量检查](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Search.cpp#L461-L467)。 | [请求匹配](../src/ed2k/kad/rpc.rs)按实际源 IP 和端口串行，检查接收时间、操作码、目标和请求数量。随机目标使用 `FIND_VALUE`（2），常规查找使用 `FIND_NODE`（11）。[查找](../src/ed2k/kad/search.rs)忽略验证包带回的转介。回环注入错误来源、错误目标与过多结果，均不能完成验证。 |
| [aMule #2432](https://github.com/amule-org/amule/pull/2432) 在节点保护开关下区分第三方提及与节点自己的证明。[#2334](https://github.com/amule-org/amule/pull/2334) 指出私网过滤必须尊重配置。 | [路由表](../src/ed2k/kad/routing.rs)只接收成功往返的节点，冲突 ID、地址、端口和版本不能覆盖健康记录。应用提供同步地址策略，环回测试只放行本机。另测同 IP、子网容量、满桶、过期、连续丢包及按距离排序。 |
| [aMule #2213](https://github.com/amule-org/amule/pull/2213) 记录请求跟踪表无界增长和伪造源导致误封的风险。 | [共享 UDP 入站管理](../src/network/udp.rs)为 BT DHT 和 Kad2 分别维护最多 256 个 /24 窗口，每秒允许每网段 16 个请求，表满不挤走活跃项。超额丢弃，不根据未经验证的 UDP 来源永久封禁。陌生端点的引导回复只含本机身份，节点查找最多返回一个转介。 |
| [aMule #1369](https://github.com/amule-org/amule/issues/1369) 报告快速启停后崩溃。[#1840](https://github.com/amule-org/amule/issues/1840) 涉及未请求的防火墙应答改变状态。 | [管理回环](../tests/ed2k/kad/management.rs)覆盖同端口反复绑定、最后句柄释放、引擎关闭、等待令牌时暂停、保留端口恢复、换网、强制代理、离线、禁用 P2P，以及丢弃迟到应答。本地接收受阻不会使健康路由失效。 |

**后续验收**　[aMule #2544](https://github.com/amule-org/amule/pull/2544) 描述 Kad UDP 混淆头携带接收方校验信息，[#2599](https://github.com/amule-org/amule/pull/2599) 区分未经验证和已证实的 UDP 可达性。本阶段只声明明文版本 5，不根据端口绑定、PONG 或路由应答断定本机公网可达。下节记录关闭 Server 后的直连查源与下载。

## E2.3.2 Kad2 直连来源与索引

本批核对 [aMule 3.2.0 发布说明](https://github.com/amule-org/amule/releases/tag/3.2.0)、[eMule 0.72a 消息号](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L599-L618)及[来源标签](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L409-L430)。上游的协议参数和本内核为限定内存、等待时间而选取的上限分别列出。

| 上游依据与故障 | 本项目实现和验证 |
| --- | --- |
| [aMule 文件查询](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Search.cpp#L605-L628)、[查找类型](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Search.cpp#L1747-L1766)和[发布身份](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Search.cpp#L776-L787)分别使用文件目标、路由节点和客户端用户哈希。 | [线格式](../src/ed2k/kad/wire/source.rs)独立处理三种标识。查源路由请求 2 项，发布路由请求 4 项。查源写入起始位置与 64 位文件长度。来源检索从版本 3 开始，发布从版本 4 开始。候选握手与声明不符时，网络层返回凭据错误，不发出文件请求。 |
| [aMule 索引应答](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Indexed.cpp#L1124-L1190)每 50 条分包，最多 300 条。空结果可不发包。[#2054](https://github.com/amule-org/amule/pull/2054)指出计数可能超出数据报剩余空间。 | [请求匹配](../src/ed2k/kad/rpc.rs)仅为已发往该端点的查源请求接收较大结果包，每包和解压结果最多 16 KiB，其余报文仍限 1024 字节。检查应答节点、文件、数量和完整标签后才交付该包。首包后限时收集，最多 6 包。空索引静默不会惩罚路由。 |
| [aMule #1700](https://github.com/amule-org/amule/issues/1700) 记录固定步长扫描大文件库时，来源续期可能晚于过期时间。[上游有效期](https://github.com/amule-org/amule/blob/3.2.0/src/include/protocol/kad/Constants.h#L39-L52)为 5 小时。 | [调度](../src/ed2k/kad/files.rs)按文件区分查源和发布时钟，调用方可用 `next` 等待最早到期的授权操作，成功发布后 4 小时允许续发。重新登记仍受原时钟约束。测试验证已校验的 4 GiB 以上文件尾片能同时启用查源和发布。海量文件库的续期覆盖率留给长时间压测。 |
| [aMule #2315](https://github.com/amule-org/amule/issues/2315) 讨论未检查 UDP 接收方校验信息时的来源伪造风险。[发布处理](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/net/KademliaUDPListener.cpp#L1200-L1349)也涉及索引距离、来源 IP 和标签边界。 | [索引](../src/ed2k/kad/index.rs)默认关闭。启用后只对实际来包端点做有界引导和随机目标往返，拒绝自填 IP、TCP 端口不一致和冲突覆盖。公网目标必须在 XOR 距离容差内。仅保留识别出的固定字段，限文件数、来源数和子网。应答等待令牌后再次检查策略和过期时间。明文往返无法证明记录归属，混淆请求的接收方校验见 E2.3.3。 |
| [aMule #2540](https://github.com/amule-org/amule/pull/2540) 说明错误解释来源类型会导致不可用的回调路径。[#2599](https://github.com/amule-org/amule/pull/2599) 说明未知可达性不能报告为已验证。 | [文件交换](../src/ed2k/kad/files/exchange.rs)把类型 1 和 4 作为 IPv4 直连来源。E2.6 单列回调，E2.7.1 保留混淆要求。IPv6 专用来源仍跳过。缺少实际入站握手时不发布直连记录。回环成功不能证明公网可达。 |

**验收**　[独立组帧](../tests/ed2k/kad/files/packets.rs)验证错误应答、超过 1024 字节的多包结果、大小过滤、用户哈希不符和索引到期。[三内核回环与授权](../tests/ed2k/kad/files.rs)验证无 Server 传输、暂停恢复、删除、手动停止分享、等待控制令牌时撤销和三倍自动停止。只有实际执行的文件正文计入分享倍率。

## E2.3.3 Kad UDP 混淆与主动可达性

线格式基于 [aMule 3.2.0](https://github.com/amule-org/amule/releases/tag/3.2.0) 的[数据报解码与封装](https://github.com/amule-org/amule/blob/3.2.0/src/EncryptedDatagramSocket.cpp#L152-L357)、[节点 ID 的四个字](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/utils/UInt128.cpp#L124-L132)和[按 IP 签发的校验值](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Prefs.cpp#L197-L205)，同时核对 [eMule 0.72a 发送实现](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/EncryptedDatagramSocket.cpp#L289-L374)。以下各项合并记录单独作为回归依据，不推断其已包含在上述发布版本中。

| 上游问题或实现细节 | 内核处理和验收 |
| --- | --- |
| [aMule #2544](https://github.com/amule-org/amule/pull/2544) 记录了关闭 Peer 混淆偏好后，Kad 报文也丢失接收方校验值的问题。 | [Kad 封装](../src/ed2k/kad/envelope.rs)独立于 Peer TCP 策略。已知 Kad 6 及以上节点按节点 ID 或返回值混淆，回包校验失败不回退明文。用 Python hashlib 与 LibreSSL 产生的固定样本核对两种头、填充、字节序、截断和源 IP 变化。MD5 和 RC4 仅用于既有线格式，不能提供消息完整性或对端身份认证。 |
| [aMule #2315](https://github.com/amule-org/amule/issues/2315) 和 [#2536](https://github.com/amule-org/amule/pull/2536) 提醒防火墙检查会引起外拨。后者列出的单次统计中，119 份第二版防火墙请求均带有效校验值，来源发布则有 850 份有效、3603 份缺失。样本不能代表全网使用率。 | 不承接由陌生 UDP 报文触发的 TCP 外拨。主动请求本机回连前要求已有节点、有效返回值和允许的地址。混淆索引请求必须通过接收方校验，之后仍需反向验证。旧版明文索引保留反向挑战，不允许已缓存混淆能力的端点降级操作索引。 |
| [aMule #1840](https://github.com/amule-org/amule/issues/1840) 报告非请求回复可改变状态。[地址回复](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/net/KademliaUDPListener.cpp#L1541-L1613) 与[回连后的确认](https://github.com/amule-org/amule/blob/3.2.0/src/ClientList.cpp#L691-L719) 是两个事件，确认通道取决于本机声明的版本。 | [TCP 探测](../src/ed2k/kad/probe.rs)把返回值限定为当轮随机票据，只在发出请求后接受对应来源的地址报告。实际入站必须匹配 IP、监听端口、Hello 身份约束与声明的 TCP、UDP 端口。允许 TCP 0xA8 或回连后来自同一 UDP 端点的 0x59，单独收到其中任何报文都不能开启发布。 |
| [aMule #2599](https://github.com/amule-org/amule/pull/2599) 记录了尚未验证却显示 UDP 正常的问题。[UDP 测试器](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/UDPFirewallTester.cpp#L109-L214)排除已有往来的观察者。[经 TCP 请求 UDP 入站](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L4012-L4094)会携带两个端口及返回值。 | [状态管理](../src/ed2k/kad/probe/state.rs)分开保存两个方向，初始未知，超时或观察有偏差时不新增成功记录。检查实际发送时刻、观察者、端口、操作码和票据。用有界近期发送记录排除同 IP 造成的误判。重复、迟到、换网前的回包不能改变新一轮结果。 |

[版本要求](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L28-L30)还包括直接回调及其他能力。当前继续声明 Kad 5，只主动测试本机，不承诺完整 Kad 6 至 8 服务能力。[独立构造对端](../tests/ed2k/kad/probes.rs)和[生命周期测试](../tests/ed2k/kad/probes/lifecycle.rs)覆盖冷启动、混淆计费、两种确认、发布、索引、错端口、暂停、换网、超时与额度。尚未用独立发布的客户端或公网 NAT 验证。

## E2.4 ED2K 来源交换与队列重询

按 [aMule 3.2.0 的发布版本](https://github.com/amule-org/amule/releases/tag/3.2.0)核对独立 SX 报文与队列重询。下表引用的 issue 是上游报告，不能据此判断发布包已经修复，也不能用作协议使用率统计。

| 上游依据与失败条件 | 内核处理和测试 |
| --- | --- |
| [aMule 发送方](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadClient.cpp#L296-L315)与 [eMule 0.72a 发送方](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/DownloadClient.cpp#L394-L398)的独立 SX2 请求均在 16 字节文件哈希前写入版本和两字节选项。[aMule 接收分支](https://github.com/amule-org/amule/blob/3.2.0/src/ClientTCPSocket.cpp#L1697-L1713)读取版本和选项后仍检查 16 字节长度。这是源码层面的互通风险。 | [编解码](../src/ed2k/sx/wire.rs)区分 SX1 的 16 字节和 SX2 的 19 字节，仅发送零选项。响应必须与同连接、同文件的在途请求匹配。未收到应答时保留原来的文件传输。独立客户端复现留在 T2。 |
| [握手能力位](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L599-L648)、[条目布局与地址顺序](https://github.com/amule-org/amule/blob/3.2.0/src/PartFile.cpp#L3350-L3468)、[写入条数](https://github.com/amule-org/amule/blob/3.2.0/src/KnownFile.cpp#L1135-L1184)和[限频常量](https://github.com/amule-org/amule/blob/3.2.0/src/include/protocol/ed2k/Constants.h#L37-L50)。 | [回环测试](../tests/ed2k/sources.rs)手工构造各版条目。限制为最多解析 501 条、回复 50 条，逐项过滤 Low ID、跨地址范围和要求混淆的来源。每文件 5 分钟、同一对端每个方向 40 分钟。仅转发仍连接且已同意供片的直连邻居。 |
| [aMule #2455](https://github.com/amule-org/amule/issues/2455)报告先到的来源会遮住 Buddy 信息。[#2464](https://github.com/amule-org/amule/issues/2464)报告单条路径失败后整条来源被丢弃。 | [直连候选](../src/ed2k/sources.rs)在同任务按端点合并，保留各渠道独立授权。拨号和握手重新核对。用[两渠道撤权测试](../tests/ed2k/server/discovery.rs)验证旧 SX 用户不会覆盖独立的 Server 授权。[Kad 测试](../tests/ed2k/kad/files.rs)验证策略变更。Low ID 保留在原报告中，尚未实现多条回调路径。 |
| [aMule #1174](https://github.com/amule-org/amule/issues/1174)报告配置范围与实际行为不一致。核对[默认重询时间](https://github.com/amule-org/amule/blob/3.2.0/src/Preferences.cpp#L1156-L1157)、[范围限制](https://github.com/amule-org/amule/blob/3.2.0/src/Preferences.cpp#L1728-L1744)、[断线后发起 UDP](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadClient.cpp#L1325-L1367)、[重询请求](https://github.com/amule-org/amule/blob/3.2.0/src/ClientUDPSocket.cpp#L1016-L1107)和[应答](https://github.com/amule-org/amule/blob/3.2.0/src/ClientUDPSocket.cpp#L1142-L1183)。 | [队列测试](../tests/ed2k/queue.rs)推进虚拟时钟，验证 15 分钟冷却、重复请求不重排、真实 TCP 和 UDP、错误端口、错误片数、负面应答、独立协议暂停与额度归还。UDP 应答缺少事务号和文件哈希，只能作为排名提示，不据此移除来源或授予传输权限。 |

## E2.5 ED2K 同服回调

对照 [aMule 3.2.0 发布记录](https://github.com/amule-org/amule/releases/tag/3.2.0)、[eMule 0.72a](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/BaseClient.cpp#L1429-L1438)与 [ed2k-server 的经典回调说明](https://github.com/andrey23127/ed2k-server)。以下约束由本机回环验证，未在公网重放上游故障。

| 上游证据与风险 | 本批实现和回归 |
| --- | --- |
| aMule 的[操作码](https://github.com/amule-org/amule/blob/3.2.0/src/include/protocol/ed2k/Client2Server/TCP.h#L41-L50)和[同服检查](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L2101-L2112)表明请求只带一个 32 位 ID。把 Low ID 当作地址或换服沿用会联系错误的 Peer。 | [请求登记](../src/ed2k/server/callback.rs)检查会话、来源、文件、授权与本机 ID。只发小端 ID。双 Low ID 在申请连接前失败。同 ID 生效期间不能跨文件重入。 |
| [Hello 中的本机 ID 和端口](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L1205-L1207)、[末尾的服务器地址](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L1355-L1368)与 TCP 源端口含义不同。 | [握手](../src/ed2k/hello.rs)核对预期用户、Low ID、Server 和声明端口。错误字段不给 HelloAnswer。只在原套接字上重询，禁止按临时端口创建直拨或 UDP 重询记录。 |
| [回调地址过滤、扩展用户与失败通知](https://github.com/amule-org/amule/blob/3.2.0/src/ServerSocket.cpp#L656-L712)涉及来自服务器的外部地址。无关联编号的失败通知不能准确匹配本地尝试。 | [邀请](../src/ed2k/server/invitation.rs)只在授权分享的任务显式等待时交付。基础字段 6 字节，含选项及用户的版本 23 字节。跨地址范围和冲突用户均拒绝。必须混淆时只在持有目标用户且策略允许时发起混淆连接。无匹配依据的 0x36 不结束其他请求，以本地时限收尾。 |
| [aMule #2464](https://github.com/amule-org/amule/issues/2464)报告一次路径失败造成整个来源丢失。[#2455](https://github.com/amule-org/amule/issues/2455)报告合并时遗失 Buddy 信息。 | [双内核与错误握手测试](../tests/ed2k/server/callback.rs)先拒绝四类不匹配，再用同一报告的独立 TCP 来源完成文件。[撤权测试](../tests/ed2k/server/callback/lifecycle.rs)覆盖慢握手、改 ID、暂停、删除、分享重开、限速等待与实际 IP 上限。Buddy 路径尚未接入。 |

**仍有限制**　无请求编号的旧回连若在静默期之后到达，且对端声明与新请求完全相同，仅凭线格式无法区分。当前采用同服同 ID 单次在途、短期抑制、预期用户检查和调用方按尝试交接套接字。未验证发布版客户端、端口映射及公网环境。

## E2.6 Kad 直接 UDP 与 Buddy 回调

复核 [aMule 3.2.0 发布版本](https://github.com/amule-org/amule/releases/tag/3.2.0)及 [eMule 0.72a 的操作码与标签](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L295-L296)。以下 issue 用来确定失败条件。回归测试使用本机临时端口和独立组帧，未据此判断公网采用率。

| 上游依据与风险 | 可复查的处理 |
| --- | --- |
| [#1926](https://github.com/amule-org/amule/issues/1926) 报告有独立 UDP 入站能力的防火墙后客户端无法发布。[#1307](https://github.com/amule-org/amule/issues/1307) 指出发布和 Buddy 选择对验证状态的判断不同。核对[类型 6 发布](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/kademlia/Search.cpp#L790-L803)。 | [调度和主动发布](../src/ed2k/kad/files.rs)共用同一个资格检查。显式监听、有效分享授权、UDP 证据和实际端口必须匹配。证据变更唤醒已在等待的 next，取到控制令牌后再次检查服务代次。 |
| [直接请求布局](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L2067-L2083)和[接收端检查](https://github.com/amule-org/amule/blob/3.2.0/src/ClientUDPSocket.cpp#L1187-L1238)使用 TCP 端口、原始用户哈希和一个选项字节。[#2518](https://github.com/amule-org/amule/issues/2518) 报告对缺少 Buddy 的来源查找零 ID。 | [来源解码](../src/ed2k/kad/wire/source.rs)要求类型 6 具有直接回调位，类型 3、5 具有完整非零 Buddy ID 及有效地址。错误的可选来源只跳过该项。直接邀请仅接收标准 19 字节正文，截断和重复包也受来源 IP 冷却。 |
| [#2455](https://github.com/amule-org/amule/issues/2455) 报告先到来源遮住 Buddy，[#2464](https://github.com/amule-org/amule/issues/2464) 报告一次失败丢失备选路线。[Buddy ID 布局说明](https://github.com/amule-org/amule/blob/3.2.0/src/KadBuddyIdLayout.h)和 [eMule 发送代码](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/BaseClient.cpp#L1440-L1449)说明需要区分 ID 和文件哈希的布局。 | [路径测试](../tests/ed2k/kad/files/callback.rs)从同一批结果保留直连、直接 UDP 和 Buddy。核对 0x95 与 0x52 的实际字节，直接 UDP 超时后通过同一用户的 Buddy 完成下载。标准 Buddy 字符串解码为四个小端字，文件哈希按 Kad 布局写出。 |
| [#1811](https://github.com/amule-org/amule/issues/1811) 指出 Buddy 转发时遗漏 ID 检查。[协商应答](https://github.com/amule-org/amule/blob/3.2.0/src/kademlia/net/KademliaUDPListener.cpp#L1659-L1687)和[接收转发](https://github.com/amule-org/amule/blob/3.2.0/src/ClientTCPSocket.cpp#L1912-L1945)分别检查 Buddy ID 和文件。 | [Buddy 客户端](../src/ed2k/kad/buddy.rs)只向已验证的联系节点请求协助。匹配 0x5a、用户和端口并完成 TCP 握手后才允许发布。转发消息还要匹配原控制连接、本机 Buddy ID、原文件及地址范围。没有开放第三方代转服务。 |
| [#2229](https://github.com/amule-org/amule/issues/2229) 涉及重复和失联 Buddy。参考[单调计时和接收时限](https://github.com/amule-org/amule/blob/3.2.0/src/KadBuddyLiveness.h#L33-L73)。 | [保活测试](../tests/ed2k/kad/files/callback/buddy.rs)用虚拟时钟穿过半帧，确认发送 Ping 不会重置接收时限。保持一条控制连接。停止分享、会话过期或 25 分钟未收有效消息即撤销，旧邀请不可跨恢复使用。 |

**待互通验证**　发布版客户端的端口映射、历史 Buddy ID 布局和跨公网地址的协助成功率仍需测量。当前只发送标准回调，未自动尝试其他 ID 布局、Mod NAT-T 或第三方中继。远端索引仍可能保留旧地址。

## E2.7.1 ED2K Peer TCP 混淆

对照 [aMule 3.2.0 发布记录](https://github.com/amule-org/amule/releases/tag/3.2.0)和 [eMule 0.72a 社区版](https://github.com/irwir/eMule/releases/tag/eMule_v0.72a-community)的代码。以下测试使用临时 TCP 和 UDP 端口，未连接公网节点。

| 上游实现或问题 | 本地行为及验收 |
| --- | --- |
| [aMule 请求和应答](https://github.com/amule-org/amule/blob/3.2.0/src/EncryptedStreamSocket.cpp#L27-L39)、[eMule 协商状态机](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/EncryptedStreamSocket.cpp#L475-L564)使用接收方用户哈希，两个方向分别协商并持续处理后续帧。 | [TCP 混淆](../src/ed2k/obfuscation.rs)检查前导、同步值、方法和填充。只实现方法 0。[独立报文测试](../tests/ed2k/obfuscation.rs)检查 0 和 255 字节填充、后续 Hello 粘包、错误应答、暂停半帧以及明文强制位冲突。 |
| [#1606](https://github.com/amule-org/amule/issues/1606) 与[已合并的 #1951](https://github.com/amule-org/amule/pull/1951)要求保留 TCP 丢弃前 1024 字节、UDP 从头使用的差异。[aMule 初始化](https://github.com/amule-org/amule/blob/3.2.0/src/RC4Encrypt.cpp#L121-L146)区分两种模式。 | 用本机 LibreSSL 3.3.6 的 MD5 和 RC4 独立生成两个方向的固定向量。复用[短写和暂不可写处理](../src/network/direct/cipher.rs)，验证多块上传、压缩正文按线上字节记账。Kad UDP 封装独立保留。 |
| [Hello 位定义](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L637-L652)和[主动发起条件](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L3660-L3672)区分支持、请求和强制。 | [SX2](../tests/ed2k/sources.rs)与 [Kad 索引](../tests/ed2k/kad/files.rs)保留来源声明。缺少支持位却声明强制时跳过该记录。有效强制记录优先。[同端点撤权](../tests/ed2k/server/discovery.rs)验证撤销 SX 后仍可独立选择 Server。 |
| [#2488](https://github.com/amule-org/amule/issues/2488)报告 Buddy 控制连接在强制混淆时被拒绝。[#2922](https://github.com/amule-org/amule/issues/2922)说明标准 Buddy 转发缺少请求者身份，并提议扩展报文。 | [Buddy 控制连接](../tests/ed2k/kad/files/callback/buddy.rs)按协商应答中的用户和选项独立混淆，核对加密后的 Ping、Pong 和转发。没有目标身份时强制模式拒绝拨号。[直接 UDP](../tests/ed2k/kad/files/callback.rs)和 [Server 扩展邀请](../tests/ed2k/server/callback.rs)另测请求者哈希及强制混淆后的文件互传。未采用提议中的扩展。 |

**仍待验证**　普通 Server 查源只返回 ID 和端口。扩展查源见下节。当前没有用发布版 eMule 或 aMule 验证公网互通，没有根据 issue 数量估算实际使用率。

## E2.7.2 ED2K Server 混淆与扩展查源

本轮核对 [aMule 3.2.0](https://github.com/amule-org/amule/releases/tag/3.2.0)、[eMule 0.72a 社区版](https://github.com/irwir/eMule/releases/tag/eMule_v0.72a-community)与 [ed2k-server 固定版本](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/CHANGELOG.md)。有冲突的说明按实际收发代码和可复现的字节序列处理。

| 上游问题与证据 | 内核处理与回归 |
| --- | --- |
| [ed2k-server #1](https://github.com/andrey23127/ed2k-server/issues/1)把首包描述为共 97 字节。[eMule 发送端](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/EncryptedStreamSocket.cpp#L405-L430)和 [aMule 发送端](https://github.com/amule-org/amule/blob/3.2.0/src/EncryptedStreamSocket.cpp#L476-L506)均在标记、公钥之后写入填充长度。[服务端读取](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/src/server/obfuscated_conn.rs#L48-L100)先读完固定字段，再按长度读。 | [协商](../src/ed2k/server/transport.rs)使用 98 字节固定部分和 0–15 字节填充。上行单条预算只有 97 字节时不拨号，98 字节时发送零填充。对端应答拆开送入，最大填充后紧接状态帧，核对两个方向的控制字节。 |
| [aMule 协商](https://github.com/amule-org/amule/blob/3.2.0/src/EncryptedStreamSocket.cpp#L662-L730)按固定宽度处理共享值，随后两个方向分别连续处理方法、填充及普通帧。 | [独立回环服务端](../tests/ed2k/server/obfuscation.rs)验证加密确认、登录、查源和保活。公钥非法、同步值错误、未知方法、填充截断时无登录。暂停后重新产生公钥。故障切换只尝试下一个明确批准的地址。 |
| [#13](https://github.com/andrey23127/ed2k-server/issues/13)指出旧常量表与实际登录字段不一致。[eMule 位定义](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L539-L541)与 [aMule 登录逻辑](https://github.com/amule-org/amule/blob/3.2.0/src/ServerConnect.cpp#L305-L317)区分支持、请求和要求。[查源选择](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadQueue.cpp#L1194-L1204)另看服务器能力。 | 登录标签按本机 Peer 策略写入 `0x0200`、`0x0400`、`0x0800` 的组合。服务器回复中 `0x0400` 用于选择扩展查询。四种策略均核对登录字节，重新分配 ID 时复查大文件能力。 |
| [#42](https://github.com/andrey23127/ed2k-server/issues/42)记录扩展查询收到普通回复。[0.9.86 更新记录](https://github.com/andrey23127/ed2k-server/blob/d843adcb528fa0f1861eba5bbc1a5d691dbbd209/CHANGELOG.md#L561-L573)说明两种回复的区别。[操作码注释](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L187-L188)曾写成 `0x08`，[eMule 解析器](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/PartFile.cpp#L2417-L2427)和 [aMule 解析器](https://github.com/amule-org/amule/blob/3.2.0/src/ServerSourceRecords.h#L60-L101)均检查 `0x80`。 | [解码器](../src/ed2k/server/wire.rs)按实际操作码区分记录，只在扩展记录的最高位置位时读取 16 字节用户哈希。普通应答不补造用户。截断、尾随和非法强制位终止当前连接。未通告 IPv6，保留 IPv4 记录边界。 |
| [#32](https://github.com/andrey23127/ed2k-server/issues/32)说明旧回调邀请缺少用户哈希。扩展查源和回调邀请各自携带的用户属于不同连接方向。 | [来源与回调测试](../tests/ed2k/server/extended.rs)验证同端点冲突隔离、无哈希来源、Low ID 身份冲突和拒绝强制模式下的明文回连。两个内核只凭有效来源提供的用户发起混淆，完成文件传输与内容校验。 |

在内核目录执行 `cargo test --offline --locked --test ed2k -- server::`。回环服务端独立构造协议字节，未运行公网 Server。混淆只用于协议互通，用户哈希仍需经 Hello 核对，可选的 SecureIdent v1 独立协商。

## E2.8 ED2K SecureIdent v1

核对 [aMule 3.2.0](https://github.com/amule-org/amule/releases/tag/3.2.0)和 [eMule 社区版 0.72a](https://github.com/irwir/eMule/releases/tag/eMule_v0.72a-community)的签名流程。按双方源码共同选择的最小范围实现，没有从 issue 数量推断真实使用率。

| 上游依据及问题 | 内核处理与回归 |
| --- | --- |
| [aMule #1308](https://github.com/amule-org/amule/issues/1308)讨论默认开启身份识别。[aMule 版本策略](https://github.com/amule-org/amule/blob/3.2.0/src/SecIdentPolicy.h#L55-L69)和 [eMule 版本选择](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/BaseClient.cpp#L1860-L1869)都在对端支持两个版本时优先 v1。 | 默认关闭，仅显式开启并匹配本机用户时通告 Hello 中的 v1 位。不兼容仅 v2 的签名，不猜公网 IP。回环验证关闭、不匹配和对端只支持 v2 时均可查询普通文件状态。 |
| [aMule 密钥长度](https://github.com/amule-org/amule/blob/3.2.0/src/include/protocol/ed2k/Constants.h#L62)、[公钥上限](https://github.com/amule-org/amule/blob/3.2.0/src/ClientCredits.h#L32)与 [eMule 定义](https://github.com/irwir/eMule/blob/eMule_v0.72a-community/srchybrid/Opcodes.h#L96)规定传统尺寸。[用户标记](https://github.com/amule-org/amule/blob/3.2.0/src/Preferences.cpp#L1083-L1086)占两个字节。 | [持久化模块](../src/ed2k/ident/key.rs)只接受本内核的专用文件，稳定用户哈希从公钥摘要生成并设置标记。重启、并发启用、路径冲突、损坏、Unix 权限及符号链接各自测试。没有导入旧客户端的身份和信用库。 |
| [公钥与签名编码](https://github.com/amule-org/amule/blob/3.2.0/src/ClientCreditsList.cpp#L358-L419)及[挑战请求与状态](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L3136-L3192)要求双方使用接收者公钥和小端挑战值。[签名发送时序](https://github.com/amule-org/amule/blob/3.2.0/src/BaseClient.cpp#L2968-L2995)允许先收到挑战。 | 保留 LibreSSL 3.3.6 独立生成的两个公钥和签名向量，验证字节序及编码。每个方向每条连接至多签名和验签各一次。公钥和挑战可交错，拒绝重复挑战、过长公钥、缺失字段和上一轮签名。 |
| [#727](https://github.com/amule-org/amule/issues/727)和 [#734](https://github.com/amule-org/amule/issues/734)分别记录状态来源不一致、未支持与失败在界面上混淆。[信用判断](https://github.com/amule-org/amule/blob/3.2.0/src/ClientCredits.cpp#L114-L131)区分识别中和已识别。 | [连接状态](../src/ed2k/task.rs)只提供一套枚举，只有成功分支携带信用索引。证明失败、换用户、换密钥及断开重连均单独测试。未验证的用户哈希不参与网络层节点合并。 |
| [RustSec 公告](https://rustsec.org/advisories/RUSTSEC-2023-0071.html)列出的修复版本从 0.10.0 开始。[RustCrypto RSA 0.10.0](https://github.com/RustCrypto/RSA/releases/tag/v0.10.0)的常规构造接口有更高的密钥长度要求。 | 锁定 0.10.0，专用兼容调用只在 [ED2K 密钥模块](../src/ed2k/ident/key.rs)使用。传统 384 位 RSA、SHA-1 不满足[现代签名要求](https://nvlpubs.nist.gov/nistpubs/specialpublications/nist.sp.800-131ar2.pdf#page=15)。只为协议兼容提供信用分组，不能作为强身份认证或任何访问凭据。 |

**本机复现**　在内核目录执行 `cargo test --offline --locked --lib ed2k::ident` 和 `cargo test --offline --locked --test ed2k -- ident:: server::callback::`。[双引擎直连](../tests/ed2k/ident.rs)与[同服回调](../tests/ed2k/server/callback.rs)先阻止下载正文，待双方在混淆连接上完成证明，再开放正文并逐字节验证文件。短连接测试还复现了入站临时来源占满目录的问题，修复后在原来源上限下逐次检查名额归还。真实发布版客户端、跨网络和跨平台仍待 T2 验证。

## K8 管理查询与持久化等待

复核 [libtorrent 2.1.3 发布记录](https://github.com/arvidn/libtorrent/releases/tag/v2.1.3)、[会话状态查询文档](https://www.libtorrent.org/reference-Session.html#post_torrent_updates)和同版本源码。下列 issue 用作故障场景，不能据此推断各实现有相同根因。

| 上游依据与失败条件 | 内核处理和验收 |
| --- | --- |
| [qBittorrent #24602](https://github.com/qbittorrent/qBittorrent/issues/24602) 报告特定磁盘后端校验期间 WebUI 无响应。[aMule #1588](https://github.com/amule-org/amule/issues/1588) 报告管理刷新等待、超时和连接中断。 | [单写者](../src/controller/worker/queries.rs)在等待存储时仍响应稳定状态查询。在[故障注入](../tests/persistence.rs#L684)中占用唯一阻塞工作线程，其他任务的快照、列表及名额查询必须在工作线程释放前完成。暂停受理仍须等待数据库。 |
| libtorrent 的[异步入口](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/session_handle.cpp#L175-L178)将状态收集放回[会话线程](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/session_impl.cpp#L5006-L5046)，文档提醒大量任务下全量查询成本较高。 | [管理端](../src/controller/management.rs)通过有界通道请求任务编号或单项快照，控制器直接读取同一份任务状态。受未提交变更影响的请求等信号后重新查询。[单槽回归](../src/controller/worker/queries/tests.rs)检查冲突读不会占满通道。全量编号仍需排序，A1 试用前要评估增量查询需求。 |
| [libtorrent #5112](https://github.com/arvidn/libtorrent/issues/5112) 报告移除通知之后仍有恢复数据通知。[2.1.3 变更记录](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L1-L11)还记录移除与待校验作业的竞争。 | 命令仍按原实例号串行推进，提交失败时保持未确认回执。查询观察者无权推进变更或重放。复用[已有的删除、重试与迟到回执测试](../tests/controller.rs)和[重启恢复测试](../tests/persistence.rs)，另测事务中止后等待查询能返回 Closed。 |

## A1.1 配置与限速诊断

| 上游依据及问题 | 内核处理与回归 |
| --- | --- |
| [qBittorrent #24787](https://github.com/qbittorrent/qBittorrent/issues/24787) 报告更新分类时清空未提交的分享限制和路径。对照 [5.2.3 的编辑接口](https://github.com/qbittorrent/qBittorrent/blob/release-5.2.3/src/webui/api/torrentscontroller.cpp#L1903-L1922)，处理函数会新建配置对象并传给会话层。 | [管理命令](../src/controller/worker/limits.rs)一次写一个范围，独立检查该范围最后一次成功操作的编号。解除上限仍保留版本。重启、裁剪回执、旧表单提交、临时覆盖、删除后重加分别验证。改限速不改策略、手动停传或其他范围。 |
| [qBittorrent #24959](https://github.com/qbittorrent/qBittorrent/issues/24959) 报告全局无限时局部分享限制失效。[发布记录](https://www.qbittorrent.org/news)与 [#24670](https://github.com/qbittorrent/qBittorrent/pull/24670) 说明设置变化后需要刷新计时器。 | 不引入分类继承。每个任务保存独立分享策略。修改时长立即重算截止时间，禁止上传正文时冻结计时，限速不撤销已有上传授权。[虚拟时钟测试](../tests/controller.rs)同时覆盖下载受限、零上传名额、运行中改策略。 |
| [libtorrent 单任务上限](https://github.com/arvidn/libtorrent/blob/v2.1.3/include/libtorrent/torrent_handle.hpp#L1279-L1346)与 [Transmission 的分层带宽](https://github.com/transmission/transmission/blob/4.0.6/libtransmission/bandwidth.cc#L136-L314)区分局部和共享约束。 | [限速报告](../src/controller/diagnostics.rs)读取与实际 I/O 相同的层次，区分显式禁止与数值上限。三协议合计 8 字节额度，HTTP 首次获批 4 字节只用 1，BT 使用 4，ED2K 取走余下 3。核对 8 字节已用、3 字节退回、未结清为零。[连接测试](../tests/network.rs)验证跨任务拒绝、断开后失效和 HTTP 复用。 |

**本机复现**　设置分享目标 6 秒，服务 1 秒后阻止上传正文 20 秒，修复前错误报告已达 6 秒。修复后[计时器](../src/task/service.rs)保持 1 秒，恢复后按可服务时间继续。普通速率上限、只限制下载或单个 Peer 均不冻结整个任务。上传并发降到零时允许原有作业收尾。

[持久化故障注入](../tests/persistence/management.rs)让写回执的事务失败，验证旧配置与未确认操作仍保留。重启以原操作号重放成功。使用临时目录模拟旧库和旧偏好值，尚未运行 Flutter 偏好插件或发布版 App。复现用 `cargo test --offline --locked --test persistence --test controller --test network -- management timed_sharing_reacts http_streams`。

## A1.2.1 HTTP 自动调度与恢复

| 上游依据和失败条件 | 内核处理与回归 |
| --- | --- |
| [aria2 #1421](https://github.com/aria2/aria2/issues/1421) 讨论 429，[#1839](https://github.com/aria2/aria2/issues/1839) 记录多连接遇到 503 后的重试需求。对照 [1.37.0 的错误分支](https://github.com/aria2/aria2/blob/release-1.37.0/src/HttpSkipResponseCommand.cc#L216-L235)与 [retry-wait 文档](https://aria2.github.io/manual/en/html/aria2c.html#cmdoption-retry-wait)，502 和 503 要避免无延迟循环。 | [重试策略](../src/runtime/retry.rs)对可恢复的 GET 使用有上限的指数退避。首个请求与后续区间共用任务级重试次数。等待期间释放驱动并发名额、窗口、连接与正文许可。重复添加不重置次数。404、证书、地址策略、存储和表示校验错误保留给显式处理。 |
| [RFC 9110 第 10.2.3 节](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3)给出秒数和 HTTP 日期两种等待格式。[curl #23838](https://github.com/curl/curl/issues/23838)与[变更记录](https://curl.se/changes.html)记录服务端等待超过本地限制时丢失错误的风险。 | [HTTP/1 与 HTTP/2 响应解析](../src/http/wire.rs)对可重试状态识别两种格式。相比本地退避取较长等待，超过上限保留状态码与等待值，绝不提前再发或报告下载完成。重复和畸形字段拒绝，超长数字不能变为短等待。[HTTP/2 测试](../tests/http/multiplex.rs)使用真实 TLS 回环。 |
| [libtorrent #5112](https://github.com/arvidn/libtorrent/issues/5112) 涉及任务移除后的迟到通知。原应用接口还需自行在暂停、继续和重启后安排驱动。 | [调度器](../src/runtime/dispatch.rs)按 TaskId 关联任务，收到控制器通知后复查暂停、在线、限速、名额与优先级。观察者离开不撤销工作。重启后只接收与原实例和地址摘要匹配的绑定。校验通过的前缀可续传，缺少原地址时不启动。 |

**本机复现**　macOS 临时目录用 `/var` 表示时，返回的实际路径可能以 `/private/var` 开头。原先用两种拼法添加同一地址和同一期望文件名，会分配第二个实例。试用入口在阻塞线程解析父目录后再提交，保留请求文件名，独占创建仍决定最终占用的名称。[应用回环测试](../tests/http/runtime.rs)还使用 `child/../out` 复现，确认不同 URL 仍各自占有文件。

本机验证使用 `cargo test --offline --locked --lib -- runtime:: server_wait_supports` 和 `cargo test --offline --locked --test http -- runtime`。未测试公网服务响应、移动网络切换、跨进程的来源保管与超大任务列表调度。

## A1.2.2 BT 通告与分享调度

| 上游依据与触发条件 | 本机处理与复核 |
| --- | --- |
| [libtorrent #6551](https://github.com/arvidn/libtorrent/issues/6551) 报告间隔内重复通告。讨论中区分了正常状态事件、不同地址和周期更新，报告没有证明单一根因。 | [发现会话](../src/bt/discovery/session/live.rs)按来源保留在途等待。重复添加、普通暂停后继续、磁力转文件和 PEX 到达不会重建已有 Tracker 会话。[混合种子与换网测试](../tests/bt/runtime/transfer.rs)检查每一代网络分别通告两个寻址值，旧站点 ID 不跨网络。 |
| [libtorrent 1.2.3 变更记录](https://github.com/arvidn/libtorrent/blob/RC_2_0/ChangeLog#L453-L454) 修复检查文件时误发完成事件。[通告选择](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/torrent.cpp#L3115-L3124)及[已有完整内容的处理](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/torrent.cpp#L8216-L8226)区分开始即完整与本轮下载完成。 | [恢复入口](../src/runtime/bittorrent/mod.rs)验证原任务和布局，[选片表](../src/bt/pieces.rs)先装载已校验片。[磁力恢复做种](../tests/bt/runtime.rs)核对首次通告 left 为零，实际向 Peer 返回内容，停止前无额外 completed 通告。 |
| [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) 限定私有种子的来源。[既有联合发现复核](#b56-联合发现和授权撤销)要求授权与实际拨号处于同一网络。 | 私有种子公开发现配置在创建文件前被拒绝。公开任务的 DHT 端口被占用时仍能经批准的 Tracker 工作。另测纯 v2 磁力只经 DHT 获得候选、强制 MSE 和片层校验，以及独立 µTP 加密传输。 |

**本机复现**　4 字节内容按 3 倍策略上传 12 字节后，连接已经停传，Tracker 仍可能等待周期重询。原因是[上传结算](../src/task/run.rs)触发的停止没有经过管理命令，等待通告的会话错过了通知。现在由实际结算唤醒发现循环。[倍率测试](../tests/bt/runtime.rs)核对正文计费、停止事件与文件保留。[迟到停止回包](../tests/bt/runtime/transfer.rs)覆盖用户在旧回包到达前重新允许分享的顺序。

本机执行 `cargo test --offline --locked --test bt -- runtime::`。未验证公网可达性、同一监听端口按任务分派入站、多机长期做种和大规模调度开销。

## A1.2.3 ED2K 查源与回调调度

| 上游依据与触发条件 | 本机处理与复核 |
| --- | --- |
| [aMule #2464](https://github.com/amule-org/amule/issues/2464) 报告 Low ID 来源的首选路径失败后，尚未尝试的路径一起被丢弃。此处用作回归场景，不据此推断各路径的使用率或受影响版本。 | [调度器](../src/runtime/edonkey/peers.rs)独立记录 TCP 端点、同服 Low ID 及 Kad 用户的信令路径。每条候选都须有自己的授权。[同一用户的回调测试](../tests/ed2k/kad/files/callback/runtime.rs)先让直接回调交付超时，再通过 Buddy 请求回连、核对 Hello 并下载。另测[同服错误回连与下一条来源](../tests/ed2k/server/runtime.rs)。 |
| [aMule 3.2.0](https://github.com/amule-org/amule/releases/tag/3.2.0) 的[查源实现](https://github.com/amule-org/amule/blob/3.2.0/src/DownloadQueue.cpp#L1048-L1070)按可用额度处理等待项。[#2110](https://github.com/amule-org/amule/pull/2110)记录大批任务使新文件迟迟拿不到首次查询的问题。 | 运行时复用[同一个 Server 驱动](../src/runtime/edonkey/services.rs)，不在每个任务内重建查源预算。[协议节奏](../src/ed2k/server/exchange.rs)按服务器 IP 控制，初始可查询 5 个文件，每 20 秒补一次。正文与控制消息继续经过引擎共享预算。[两任务联测](../tests/ed2k/server/runtime.rs)检查复用登录、离线撤销、重新登录和完成发布。未据此验证大批量任务的等待分布。 |

**本机回归**　[队列重询](../tests/ed2k/queue.rs)先在真实 TCP 连接排队，断线后将时钟推进到重询时刻。第一轮 UDP 更新排名，第二轮丢包。发送后满 20 秒允许重新申请 TCP，UDP 继续遵守 15 分钟冷却。另测 [Kad 端口占用时显式来源仍能下载](../tests/ed2k/kad/files.rs)、[排队期间采用 SX2 引荐](../tests/ed2k/sources.rs)、[握手撤销、恢复冲突和倍率停传](../tests/ed2k/runtime.rs)。

本机执行 `cargo test --offline --locked --test ed2k -- runtime`。回环环境下由测试监听器按显式任务交付连接。没有验证公网 NAT、真实客户端互通或多任务共享同一监听器时的分派策略。

## A1.2.4 三协议应用调度

| 上游依据与触发条件 | 本机处理与复核 |
| --- | --- |
| [libtorrent #2290](https://github.com/arvidn/libtorrent/issues/2290) 讨论移除任务后仍收到 Tracker 通知。异步停止通告可能晚于移除请求。[Tracker 实现](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/tracker_manager.cpp#L428-L470)在部分撤销时保留 `stopped`。[更新记录](https://github.com/arvidn/libtorrent/blob/RC_2_0/ChangeLog#L357-L373)也记录过暂停会话导致通告失败。 | [本机回归](../tests/mixed/runtime/lifecycle.rs)让 Tracker 收到停止通告后暂不回复。原先按顺序退出时，HTTP 和 ED2K 会一起等到 BT 超时。现在[各驱动并行退出](../src/runtime/dispatch.rs)，对端先观察到三条正文连接关闭，再回复通告。控制器最后提交状态。 |
| [libtorrent 带宽调度](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/bandwidth_manager.cpp#L155-L190)依据在等请求及优先级计算通道需求。需要检查等待者变化后共享额度是否仍被闲置协议占用。 | [共享额度测试](../tests/mixed/runtime/traffic.rs)先令三路下载排队，单独限制 HTTP，再令两个分享方与它同时竞争。热改总上限后仍执行 HTTP 任务上限。另测暂停、删除逐项移除等待者，以及释放一个连接名额后 HTTP 自动准入。 |

**停止通告与退出重叠**　发布版复跑时偶发多出一条连接。[固定复现](../tests/bt/runtime.rs)在下载完成后关闭分享，读取首条 `stopped` 后暂不回复，立刻关闭应用。原先驱动丢弃对回包的等待，退出分支会再发一条相同通告。现在[会话](../src/bt/tracker/session.rs)在地址及拨号额度获准后标记停止请求正在收发，正常拿到结果就清除。等待被中断时，退出只做本地撤销。这个约束针对应用退出引起的重复通告，保留 UDP 协议自身的重传规则。另测[停止回复较晚时重新开启分享](../tests/bt/runtime/transfer.rs)。

**本机另行复现**　[解析后换网](../tests/mixed/runtime/lifecycle.rs)会使 HTTP 旧地址登记失效。原先关闭自动重试后任务会直接失败。现在仅在网络代次已变化时将旧登记失效按撤销处理，重新解析并审批。新策略拒绝时仍以 `HttpError::Policy` 结束，拨号次数为零。该问题来自本机联测，不能据此推断上游存在同一缺陷。

运行 `cargo test --offline --locked --test mixed -- runtime::` 和 `cargo test --offline --locked --test bt -- runtime::shutdown_during_pending_stop`。另用[回环发现服务](../tests/mixed/runtime/discovery.rs)核对 P2P 禁用和退出后的端口复用。短时回环没有测量长期公平性、真实网络切换时延或公网可达性。

## 共享 TCP 与 µTP 入站监听

沿用 [BT 通告和分享](#a122-bt-通告与分享调度)、[同服回调](#e25-ed2k-同服回调)、[Kad 回调](#e26-kad-直接-udp-与-buddy-回调)及[扩展查源](#e272-ed2k-server-混淆与扩展查源)的上游复核。以下是本项目针对共享端口增加的回归条件。

| 条件 | 本机验收 |
| --- | --- |
| BT 私有任务与公开任务复用引擎，或节点只发送部分握手 | [公开任务分派](../tests/bt/runtime.rs)验证未知哈希和私有种子均不能接入，拆开的有效握手能下载并继续分享。[加密要求](../tests/bt/runtime/transfer.rs)验证启用强制模式后拒绝明文。 |
| µTP 半握手遇到协议暂停、离线、换网或端口被占用 | [端口与握手](../tests/bt/runtime/transfer.rs)验证没有公开任务时不应答 SYN、暂停 ED2K 不影响 BT、暂停 BT 回收入站名额，切换网络后重新绑定。通告端口占用时临时端口只用于出站。 |
| 两个 ED2K 文件同时分享 | [首个文件请求](../tests/ed2k/runtime.rs)决定本连接可读取的文件。逐一核对内容与两项任务的上传计数，暂停后连接关闭。 |
| 同服 Low ID 缺少用户哈希，普通连接已满 | [回连分派](../tests/ed2k/server/runtime.rs)用四个普通连接占满非预留名额。错误 ID 无应答，正确 ID 在同一端口完成下载。未匹配的连接不能将预留名额转作普通上传。 |
| Kad 信令和 TCP 回连的可达性不同 | [Kad 运行时回归](../tests/ed2k/kad/files/callback/runtime.rs)从重启恢复的文件获得实际入站握手证据，随后对另一个文件发起 UDP 回调请求。TCP 回连复核来源、端口和用户。独立用例继续覆盖直接路径失败后改走 Buddy。 |
| 全局暂停与反向上传撤销同时发生 | [混合传输](../tests/mixed/control.rs)让四个缓冲及一个等待项同时竞争。撤销后不重新申请已暂停的上传通道，核对缓冲、连接、带宽及磁盘用量归零。 |

在 macOS arm64 配好独立参考端后执行 `cargo test --locked --offline --test bt libtorrent_pure_v2 -- --include-ignored`。常规回归执行 `cargo test --locked --offline --test bt --test ed2k shared_listener` 和 `cargo test --locked --offline --test mixed control::`。桌面库的[原生冒烟测试](../scripts/smoke_native.py)另查默认关闭、按协议启用、端口冲突和退出回收。回环测试不验证公网 NAT 或移动系统后台行为。

### 入站握手名额与内存复核

macOS 调试应用内的 Rust 发布库通过 `scripts/smoke_native.py` 的 `test_inbound_handshake_capacity_and_recovery`。同一回环 IP 同时建立 8 条 ED2K 连接，每条只发送首字节。第 9 条必须被关闭。此时 `network.inbound` 和 `network.occupied` 均为 8，`connected` 和 `streams` 均为 0。前 8 条关闭后等待用量归零，再开始新一轮。

另一次在同一 Python 宿主内先预热两轮，再调用 `handshake_batch` 200 轮。每轮都验证用量归零，以下各采样点在归零后再等约 30 毫秒。文件描述符按 `/dev/fd` 项数扣除枚举目录的描述符。RSS 用 `ps` 读取，包含 Python、模拟对端与动态库。

| 预热后的轮数 | 进程 RSS（KiB） | 文件描述符 | 入站 / 总占用 / 任务通道 |
| --- | ---: | ---: | --- |
| 0 | 39,440 | 13 | 0 / 0 / 0 |
| 1 | 39,504 | 13 | 0 / 0 / 0 |
| 10、50、100、150 | 39,552 | 13 | 0 / 0 / 0 |
| 200 | 39,568 | 13 | 0 / 0 / 0 |

本轮进程 RSS 净增 128 KiB，不能据此估计单条连接的成本或排除长时间传输中的泄漏。

### µTP 端口重建

在 macOS 调试应用包内加载 Rust 发布库，使用回环地址和 BT 入站开关。预热后空载执行 200 轮离线、网络变更和重新上线。每轮离线后都实际用另一个 UDP 套接字绑定原端口，释放后再上线，并核对 `inbound.bt_utp` 和 `network.utp_bound`。引擎停止后同一端口号的 TCP 和 UDP 均能重新绑定。

| 轮次 | Python 及动态库进程 RSS（KiB） | 文件描述符 | 入站及总连接占用 |
| --- | ---: | ---: | ---: |
| 0 | 38,336 | 13 | 0 |
| 1 | 38,368 | 13 | 0 |
| 10 | 38,432 | 13 | 0 |
| 50、100、150、200 | 38,480 | 13 | 0 |

采样口径与上方半握手测试相同。这里模拟的是内核网络策略变更，尚未测试实体设备切换基站、跨 NAT 或系统后台休眠。

## 资源和连接验收

这次从 BT 和 ED2K 各选取三份代码库。把发行说明和源码中可确认的修复，与用户报告和功能提议分开。后两者只提供测试场景。下表将场景映射到本项目的断言，不推断两个实现有相同根因。

| 参考实现 | 升级或问题记录 | 本项目验收 |
| --- | --- | --- |
| libtorrent | [1.2.14 变更](https://github.com/arvidn/libtorrent/blob/RC_2_0/ChangeLog#L354-L358)修复关闭 DHT 后仍积累候选的问题。[DHT 存储](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/kademlia/dht_storage.cpp)会批量淘汰过期数据。[#4412](https://github.com/arvidn/libtorrent/issues/4412)报告重连问题。 | [关闭发现](../tests/mixed/runtime/discovery.rs)后无 P2P 端口和查源活动，HTTP 可完成。[DHT 过期](../src/bt/dht/store.rs)只保留仍有有效地址的种群。[换网恢复](../tests/mixed/runtime/lifecycle.rs)不花费 HTTP 重试次数。 |
| Transmission | [4.1.5](https://github.com/transmission/transmission/releases/tag/4.1.5)与 [#9261](https://github.com/transmission/transmission/pull/9261)约束未收齐块的总内存。[#7507](https://github.com/transmission/transmission/issues/7507)报告路由器连接统计与客户端 Peer 上限不同，无法从该现象直接推断超限。 | [BT 断流](../tests/bt/control.rs)每轮检查正文窗口归零。[连接总量](../tests/network/churn.rs)覆盖尚未匹配的握手及不同协议争用。[预留回调](../tests/network/races.rs)确认同一份名额不会重复计入。 |
| qBittorrent | [4.0.4 变更记录](https://github.com/qbittorrent/qBittorrent/blob/master/Changelog)和 [#7745](https://github.com/qbittorrent/qBittorrent/issues/7745)涉及 µTP 与局域网限速选项。[#25071](https://github.com/qbittorrent/qBittorrent/issues/25071)提议缓解集中激活时的连接压力。 | [纯 v2 和 µTP](../tests/bt/utp.rs)在回环地址仍服从动态全局额度。[集中恢复](../tests/network/churn.rs)时限制单秒拨号数，换网不重置窗口。 |
| aMule | [3.1.0 的 #1424](https://github.com/amule-org/amule/releases/tag/3.1.0)清理已离开客户端的 EC 增量缓存。[#610](https://github.com/amule-org/amule/issues/610)报告队列满但缺少活跃用户。[3.2.0](https://github.com/amule-org/amule/releases/tag/3.2.0)与 [#2110](https://github.com/amule-org/amule/pull/2110)调整新任务查源优先级。[#2455](https://github.com/amule-org/amule/issues/2455)和 [#2464](https://github.com/amule-org/amule/issues/2464)涉及同一用户的备用路径丢失。 | 本项目没有 EC，取其断线回收场景。[入站分享](../tests/ed2k/peers.rs)后清理 Peer，[远端队列](../src/ed2k/queue.rs)保留必要冷却。[Server 查源](../tests/ed2k/server/discovery.rs)重登录后仍受原预算约束，新任务优先，同地址不同授权相互独立。[直接回调失败](../tests/ed2k/kad/files/callback/runtime.rs)后保留 Buddy。 |
| eMule Community | [0.70b](https://github.com/irwir/eMule/releases/tag/eMule_v0.70b-community)修复文件散列回归并移除 PeerCache。[RemoveSource](https://github.com/irwir/eMule/blob/master/DownloadQueue.cpp#L667-L722)展示了删除来源时需要处理的多处引用。 | [独立散列向量和损坏块](../tests/ed2k/integrity.rs)检查错误正文计费但不分享，重试后可覆盖。[入站重连](../tests/ed2k/peers.rs)保证临时地址移除后，已验证文件仍可分享。未引入 PeerCache。 |
| MLDonkey | [历史更新 2.02-22](https://github.com/ygrek/mldonkey/blob/master/docs/ChangeLog.old#L4524-L4526)修复 eDonkey 单文件来源上限。仅用作容量边界的历史参考。 | [来源容量](../tests/network/churn.rs)设为每任务一条。双向通道及克隆存续期间不抢占，最后一份释放后允许登记新来源。 |

### 新增用例与修复

新增 8 项。前三项在修复前均触发了断言失败。另在原有回调预留测试中补充总占用断言。

| 测试名或所在文件 | 验收条件及结果 |
| --- | --- |
| [BT 入站](../tests/bt/control.rs) `inbound_churn_reclaims_temporary_sources_and_partial_piece_windows` | 请求 16 KiB 后只发出部分消息便断开。原先第 1 轮就残留临时来源。现在由[入站登记句柄](../src/network/direct.rs)统一回收，最后一份通道结束时删除临时来源。未收齐的数据不能成为可恢复进度。 |
| [BT DHT](../src/bt/dht/store.rs) `one_active_swarm_cannot_keep_cold_peer_vectors_alive` | 建立 128 个种群，只续期一个。原先仍保留 128 项。到期后首次访问应只剩一项，再到期即清空。 |
| [ED2K 队列](../src/ed2k/queue.rs) `polling_drops_expired_ranks_but_keeps_the_cooldown_of_revoked_peers` | 旧实现隐藏撤权排名后，轮询仍保留 128 项。现在保留仍在冷却的记录，重询期结束再回收。过期的普通排名同步回收。两张表原来都有容量上限。 |
| [ED2K 分享](../tests/ed2k/peers.rs) `inbound_churn_reclaims_peer_and_source_without_losing_shared_data` | 每轮真实 TCP 握手、排名、授权、请求和上传 4 字节，逐次核对正文与清理，最后核对累计上传。 |
| [连接管理四项](../tests/network/churn.rs) | 2,048 条来源到期时保护 128 份通道和续期项。两份连接额度用尽时，未完成握手也占位。双向通道、克隆与换网不误释放。同一时刻恢复 48 个任务，8 次每秒的拨号窗口在换网后仍生效，到 999 ms 不能再拨，到 1 s 才重新放行。 |

### 复跑与内存测量

本机 macOS Release 的专项筛选共 21 项通过，已包含在当时的 509 项全量测试中。后续新增场景和统计口径见[源码覆盖率与回归测试](coverage.md)。除上表外，包含 [Kad 文件索引](../src/ed2k/kad/index.rs)的容量、过期、续期与发布者约束。以下命令在内核目录运行。

```sh
cargo test --offline --locked --release --lib --test bt --test ed2k --test mixed --test network -- \
  churn:: inbound_churn one_active_swarm polling_drops_expired only_pending_ed2k kad::index:: \
  pure_v2_magnet_and_file_use_same_port p2p_off_blocks network_rotation_restarts \
  budget_survives_relogin runtime_retries_same_kad server_and_sx_merge zero_filled_files wrong_md4_is_charged

cargo test --offline --locked --release --no-run --test bt --test ed2k --test network --test mixed
```

取第二条命令输出中各测试可执行文件的路径。macOS 上用 `KERNEL_CHURN_ROUNDS=1024 /usr/bin/time -l "$bin" inbound_churn --nocapture` 运行 BT 或 ED2K，`bin` 指向对应的测试程序。对 network 使用 `/usr/bin/time -l "$bin" churn::expired_sources_release --nocapture`。每个单元格为新进程单次运行的 `maximum resident set size`，以字节除以 1,048,576 换算为 MiB。每个进程内部保留同一个任务，重复建立和关闭回环 TCP 连接。

| 峰值 RSS | 32 轮 | 1,024 轮 | 8,192 轮 |
| --- | ---: | ---: | ---: |
| BT 未收齐块后断开 | 8.719 MiB | 8.797 MiB | 8.875 MiB |
| ED2K 上传后断开 | 9.219 MiB | 9.266 MiB | 9.375 MiB |

[每轮断言](../tests/common/churn.rs)检查活动上传下载数、连接总占用、入站、在拨、退出中、已连接、通道、正文窗口及全局限速的在手额度和等待数。两组都归零。来源另按协议检查，允许 ED2K 有效的初始下载来源继续存在。常规运行每组 32 轮，可用 `KERNEL_CHURN_ROUNDS` 指定 1 至 8,192 轮。高轮次建议分开运行，给系统回收临时端口留出时间。第一次连续运行时，ED2K 测试客户端在建立连接前收到 `AddrNotAvailable`。测试端改为复用一个监听端口后，独立复跑三档都通过。

来源测试进程峰值为 6.734 MiB。2,048 次登记的 p95 为 28.542 µs，512 次用量查询的 p95 为 83 ns，首次批量过期清理所在的查询为 52.334 µs。[优化前后对照与取样方法](architecture-review.md#来源登记和过期回收)另列首轮结果。

另用 `/usr/bin/time -l "$bin" "$filter" --nocapture` 分别运行 mixed 程序的下面三项，`filter` 取第一列中的测试名。三者也在全量测试中。

| 过滤条件 | 场景与结果 | 峰值 RSS |
| --- | --- | ---: |
| [`five_tcp_flows_share_limits_and_reuse_spare_capacity`](../tests/mixed/rates.rs) | ED2K 下载限为 1 B/s，其他四路完成 64 KiB。解除单任务限速后原连接收完末块。 | 30.063 MiB |
| [`every_flow_progresses_and_local_upload_throttling_is_not_peer_idle`](../tests/mixed/rates.rs) | 五路同时传输，三路下载 48 KiB 用时 2.002 s，两路上传 32 KiB 用时 2.668 s。等待上传令牌不触发 Peer 空闲断开。 | 30.406 MiB |
| [`shared_tokens_follow_three_downloads_then_two_uploads_and_one_slow_download`](../tests/mixed/runtime/traffic.rs) | 应用调度下 HTTP 保持低速，BT、ED2K 下载后继续上传，达到各自分享目标后停传。核对三份文件和额度归还。 | 12.281 MiB |

前两项的[测试准备](../tests/mixed.rs)还会在进程内构造整个 ED2K 分片，结束时整文件读回校验。第三项的数据量和准备步骤不同，不能通过三组峰值之差来推断调度层开销。

RSS 包含测试框架、运行库和分配器保留的空间。这里的轮数是顺序重连次数，无法换算为单个并发连接的开销。此结果不排除长时间运行中的缓慢增长。后续 T2 需单独采样并发大文件、长时间上下行混跑、空闲回落和真实客户端互通，结合进程内存趋势、系统套接字、文件描述符和内核用量一起判断。

### 多任务与并发连接的回收

沿用上文对未收齐数据、换网和连接容量的检查，进程用量和内核占用分别取样。[原生库压力测试](../native/README.md#本机资源验收)覆盖批量建删、回环传输、做种与禁网。以下回归不要求访问公网。

| 回归 | 边界 |
| --- | --- |
| [任务注册和并发恢复](../src/task/registry/tests.rs) | 最后一个句柄释放就移除弱引用。保留句柄、并发恢复、同编号旧实例迟到析构均不会丢掉新实例。批量删除后收缩任务、限速与 Tracker 索引。 |
| [Peer 退避](../src/runtime/bittorrent/peers.rs) | 候选多次轮换后，迟到的旧结果不能把历史表撑过来源上限，也不能挤掉当前候选的冷却时间。 |
| [BT 连接复用](../tests/bt/runtime/peer_lifecycle.rs) | 在同一连接上反复撤消部分正文和暂停做种。复用期间收回请求窗口，换网时回收旧来源和连接。 |
| [ED2K 上传与备用接管](../tests/ed2k/runtime/lifecycle.rs) | 不相关、忽略或拒绝的控制消息不延长上传空闲期限。三个 Peer 并行时，半块超时交给备用连接，暂停取消请求和排位，未校验正文不计入进度。 |
| [连接池换网](../tests/network/churn.rs) | 四个任务按每秒 20 次拨号逐步填满 128 个名额。开启回调预留时普通连接只用 126 个。更换网络后旧一代名额全部可用。 |

```sh
KERNEL_CHURN_ROUNDS=4320 cargo test --locked --test bt one_peer_recycles_windows
KERNEL_CHURN_ROUNDS=512 cargo test --locked --test bt network_rotations_reclaim
KERNEL_CHURN_ROUNDS=1024 cargo test --locked --test ed2k runtime::lifecycle
KERNEL_CHURN_ROUNDS=512 cargo test --locked --test network full_pool
```

BT 和 ED2K 使用回环 TCP 并推进 Tokio 时钟。连接池使用内存驱动。虚拟时长只验证定时和资源生命周期，真实运行时长另由原生库压测记录。

## 既有管理问题的复核

| 依据 | 已验证的行为 | 尚待验证 |
| --- | --- | --- |
| [aMule #2335](https://github.com/amule-org/amule/issues/2335) → [#2340](https://github.com/amule-org/amule/pull/2340) | [首项暂停](../tests/ed2k/peers.rs) 后以默认启动选项再次添加，重启后再添加。保持原任务 ID，连接在拨号前被拒绝，控制消息和正文均为零。暂停期间不发 [Server](../tests/ed2k/server/discovery.rs) 和 [Kad2](../tests/ed2k/kad/files.rs#L186) 查询。 | T2 验证真实客户端在暂停和重启前后的来源可见性。 |
| [libtorrent #4604](https://github.com/arvidn/libtorrent/issues/4604) → [#4610](https://github.com/arvidn/libtorrent/pull/4610) | [控制器](../tests/controller.rs) 等待两个方向释放许可。[混合任务](../tests/bt/hybrid/integrity.rs) 在片中途暂停，重启切换网络，未完成片不会发布。 | T2 在真实磁盘校验进行中反复暂停、立即继续，注入迟到回包。 |
| [libtorrent 删除和等待校验的竞争](https://github.com/arvidn/libtorrent/blob/v2.1.3/ChangeLog#L1-L8) | [存储](../tests/storage.rs) 等待读取退出并核对文件归属。[三协议混跑](../tests/mixed/control.rs) 检查删除后重加的实例隔离。 | T2 在排队校验和删除并发时重加同路径，检查迟到结果。 |
| [libtorrent #5121](https://github.com/arvidn/libtorrent/issues/5121) → [#5160](https://github.com/arvidn/libtorrent/pull/5160) | 本内核仅恢复已同步、已校验且已提交的范围。[异常退出和事务故障](../tests/persistence.rs) 及[已封片重试](../tests/bt/exchange.rs) 检查失败时的发布和恢复边界。 | T2 真实断电、空间不足和跨平台文件系统。 |

## 后续批次需复查

- **A1、T2** [aMule #1943](https://github.com/amule-org/amule/issues/1943) → [#1976](https://github.com/amule-org/amule/pull/1976) 涉及状态显示。检查空间不足、分配中、手动暂停和等待调度可区分。另测满盘时停止本盘分配，其他盘继续。

在内核目录执行以下命令可复查相关用例。完整验收命令见 [README](../README.md#离线验收与边界)。

```sh
cargo test --locked --lib bt::mse::
cargo test --locked --test bt mse -- --include-ignored
cargo test --locked --test bt hybrid::
cargo test --locked --test bt magnet -- --include-ignored
cargo test --locked --test bt tracker
cargo test --locked --lib --test bt dht -- --include-ignored
cargo test --locked --lib --test bt pex -- --include-ignored
cargo test --locked --lib --test bt utp -- --include-ignored
cargo test --locked --test bt discovery::
cargo test --locked --lib controller::worker::queries
cargo test --locked --test controller --test persistence
cargo test --locked --test persistence delayed_storage -- --nocapture
cargo test --locked --test ed2k first_download_stays_paused_across_duplicate_add_and_restart
cargo test --locked --test ed2k server::
cargo test --locked --test ed2k server::discovery::
cargo test --locked --test ed2k server::publishing::
cargo test --locked --test ed2k server::callback::
cargo test --locked --lib --test ed2k kad::
cargo test --locked --test ed2k kad::files::
cargo test --locked --test ed2k kad::files::callback::
cargo test --locked --lib ed2k::obfuscation::
cargo test --locked --lib network::direct::cipher::
cargo test --locked --test ed2k obfuscation::
cargo test --locked --test ed2k
cargo test --locked --lib ed2k::kad::envelope::
cargo test --locked --test ed2k kad::probes::
cargo test --locked --test ed2k -- sources:: queue:: server_and_sx
cargo test --locked --lib network::udp::
```
