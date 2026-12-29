# BitTorrent 通信协议与事件字典

本文按轻取 Rust 内核支持的范围说明 Tracker 通告和 Peer 通信。消息编号按网络报文取值，Rust 类型用于对照源码。标为“本实现”的限制仅适用于当前内核。

[通信时序](#flow) · [Tracker 通告](#tracker) · [Peer 握手与正文](#peer-wire) · [扩展消息与打洞](#extensions)

多字节整数均采用大端字节序。`u8`、`u16`、`u32`、`u64` 分别占 1、2、4、8 字节。`[N]` 表示固定 N 字节。bencode 的整数用 `i数字e` 表示，字节串用十进制字节长度、冒号和内容表示，字典用 `d...e` 包裹。

<a id="flow"></a>

## 1. 从任务到有效数据

Tracker 负责交换候选地址，Peer 之间直接传输元数据和正文。下图以缺少元数据的磁链为例，已有完整种子文件时可跳过元数据请求。

```mermaid
sequenceDiagram
    participant K as 任务驱动
    participant T as Tracker
    participant P as Peer
    participant S as 存储与校验
    K->>T: Started（每个获准站点独立通告）
    T-->>K: 间隔和候选地址，允许为空
    Note over K: 合并 Tracker、DHT、PEX、显式候选
    opt 磁链缺少元数据
        K->>P: 握手并请求 ut_metadata
        P-->>K: 元数据块
        K->>K: 核对资源标识、确认文件布局
    end
    par 继续发现
        K->>T: Regular（本站到期）
        T-->>K: 新候选
    and 正文传输
        K->>P: TCP 或 µTP 建连、BT 握手
        P-->>K: 扩展能力、Bitfield 或 Have
        K->>P: Interested
        P-->>K: Unchoke 或指定分片的 Allowed Fast
        loop 多个块组成一个分片
            K->>P: Request
            P-->>K: Piece（一个块）
            K->>S: 提交收到的块
        end
        S-->>K: 整片校验通过
        K->>P: Have（已验证的分片）
    end
    opt 本会话取得整份资源
        K->>T: Completed
    end
    opt 正常结束通告且有机会收尾
        K->>T: Stopped
    end
```

这是典型时序。来源可并行返回，元数据和正文可由不同 Peer 提供。握手双方都能发送消息，可同时上传和下载。暂停、强制删除或进程退出可能直接撤销请求，不保证发送 `Stopped`。

<a id="tracker"></a>
## 2. Tracker 请求和响应

[HTTP(S) Announce](#http-tracker) · [HTTP(S) Scrape](#http-scrape) · [UDP Connect](#udp-tracker) · [UDP Announce](#udp-announce) · [UDP Scrape](#udp-scrape) · [UDP Error](#udp-error)

本章列出公网 HTTP(S) 和 UDP Tracker 的基础报文、所引 BEP 扩展及常见实现参数。**必填性按协议判断**，最后一列单独标记当前 Rust 内核的行为。草案和历史扩展需要双方支持。站点自定义的身份参数、私有扩展及通用 HTTP 头没有统一的固定全集。字段名中的空格、下划线和大小写按线上形式保留。

- **Announce** 登记或更新本机状态，通常返回可连接的候选地址。
- **Scrape** 查询资源的数量统计，不登记本机，不返回候选地址。
- **UDP Connect** 在查询前取得临时凭据。HTTP(S) 不使用这种应用层报文。

<a id="tracker-events"></a>

### 2.1 Announce 事件对照

| 含义 | HTTP 查询参数 | UDP event 数值 | Rust |
| --- | --- | ---: | --- |
| 周期通告 | 省略 `event` 或使用空值 | 0 | `Regular`，省略参数 |
| 本次会话完成整份资源，启动时已完整则不补发 | `event=completed` | 1 | `Completed` |
| 开始向站点通告 | `event=started` | 2 | `Started` |
| 结束通告 | `event=stopped` | 3 | `Stopped` |
| 部分做种，仍缺部分文件但已无下载需求 | `event=paused` | BEP 15 未定义 | 未发送，[BEP 21](https://www.bittorrent.org/beps/bep_0021.html) 扩展，不能等同用户按下暂停 |

混合种子可以对同一站点分别发起 V1 和 V2 通告。`info_hash` 始终按 20 字节传递，V1 使用完整资源标识，V2 使用完整标识的前 20 字节。`left` 按整份资源计算，选中文件全部完成时仍可能大于 0。参见 [BEP 3](https://www.bittorrent.org/beps/bep_0003.html) 和 [BEP 52](https://www.bittorrent.org/beps/bep_0052.html)。

<a id="http-tracker"></a>

### 2.2 HTTP(S) Announce

#### 2.2.1 请求 · 客户端 → Tracker

使用 GET，路径由站点给出，通常为 `/announce`。参数放在 URL 查询串，正文为空。二进制值按原始字节进行百分号编码，不传十六进制展示串。以下是[基础协议](https://www.bittorrent.org/beps/bep_0003.html)、[紧凑地址扩展](https://www.bittorrent.org/beps/bep_0023.html)、[多地址扩展](https://www.bittorrent.org/beps/bep_0007.html)和[常见约定](https://wiki.theory.org/BitTorrentSpecification)的对应关系。

| 查询参数 | 类型 / 单位 | 必填性 | 中文含义与取值 | 当前内核 |
| --- | --- | --- | --- | --- |
| `info_hash` | 20 字节 | 必填 | 本次通告所属资源的网络标识 | 发送 |
| `peer_id` | 20 字节 | 必填 | 本客户端身份，对应 Peer 握手中的标识 | 发送 |
| `port` | 十进制端口 | 必填 | 对外公布的 Peer 监听端口，和当前 HTTP 连接的源端口用途不同 | 发送 |
| `uploaded` | 非负整数，字节 | 必填 | 累计上传的正文量 | 发送 |
| `downloaded` | 非负整数，字节 | 必填 | 累计下载的正文量 | 发送 |
| `left` | 非负整数，字节 | 必填 | 仍需下载的资源字节数，不能简单用总长减 downloaded | 发送，元数据未知时用非零占位 |
| `event` | 文本 | 可选 | 生命周期事件，见 2.1 | 周期请求省略 |
| `ip` | 地址文本 | 可选 | 声明本机地址，省略时站点可从连接来源推断 | 不发送 |
| `compact` | 0 或 1 | 可选 | 1 偏好紧凑端点串，0 偏好字典列表。实际格式由站点决定 | 固定 1 |
| `no_peer_id` | 0 或 1 | 可选 | 1 允许普通列表省略 `peer id`，紧凑列表本来就不带身份 | 不发送 |
| `numwant` | 整数，个 | 可选 | 希望得到的候选数，0 表示不索取，省略由站点决定 | 停止 0，其他 50 |
| `key` | 客户端生成的标识 | 可选，建议 | 同一资源会话内保持稳定，便于站点关联多地址通告 | 8 位十六进制文本 |
| `trackerid` | 字节串 | 条件 | 站点先前签发 `tracker id` 后，后续请求向原站点回送 | 有值时发送 |

#### 2.2.2 可选请求扩展

下表区分历史方案和实现约定。当前内核不主动生成这些参数。站点给出的原始 URL 可以已有额外路径或查询参数，含义由该站点决定。

| 参数 | 类型 / 条件 | 中文含义 | 来源 |
| --- | --- | --- | --- |
| `ipv4` | IPv4 文本，可选 | 额外声明 IPv4 地址，现已不建议使用 | [BEP 7](https://www.bittorrent.org/beps/bep_0007.html) 旧版 |
| `ipv6` | IPv6 文本，可选 | 额外声明 IPv6 地址，现已不建议使用 | BEP 7 旧版 |
| `corrupt` | 整数，字节 | 校验失败的数据量 | [libtorrent 实现](https://github.com/arvidn/libtorrent/blob/RC_2_0/src/http_tracker_connection.cpp) |
| `redundant` | 整数，字节 | 重复或冗余下载量 | libtorrent 实现 |
| `supportcrypto` | 1，可选 | 支持 Peer 消息流加密 | [MSE 约定](https://wiki.vuze.com/w/Message_Stream_Encryption) |
| `requirecrypto` | 1，可选 | 要求 Peer 使用加密连接 | MSE 约定 |
| `cryptoport` | 端口，配合 `port=0` | 单独声明只接受加密连接的端口 | MSE 约定 |
| `sha_ih` | 20 字节，替代 `info_hash` | 历史地址混淆扩展使用的资源标识，关联的地址和端口编码也有变化 | [BEP 8](https://www.bittorrent.org/beps/bep_0008.html) 历史扩展 |

#### 2.2.3 成功响应 · Tracker → 客户端

响应正文为 bencode 字典。HTTP 状态与字典中的业务结果分开判断。`interval` 为必填项，BEP 3 的成功响应还包含 `peers`。当前解析器也接受只有 `peers6` 的地址集合。空列表合法。

| 字典原键 | 类型 / 单位 | 必填性 | 中文含义 | 当前内核 |
| --- | --- | --- | --- | --- |
| `interval` | 整数，秒 | 必填 | 建议的周期通告间隔 | 读取 |
| `peers` | 字节串或字典列表 | 基础必填 | IPv4 紧凑端点串或普通节点列表 | 两种均读取 |
| `peers6` | 字节串 | 可选 | IPv6 紧凑端点串，可与 peers 同时出现 | 读取 |
| `min interval` | 整数，秒 | 可选 | 站点要求的最小重询间隔 | 和 interval 取较大值，再限制至 60 秒～7 天 |
| `tracker id` | 字节串 | 可选 | 站点分配的标识，下次请求字段拼作 `trackerid` | 保存，最长 256 字节 |
| `complete` | 整数，个 | 可选 | 当前持有完整资源的节点数 | 读取为 `seeders` |
| `incomplete` | 整数，个 | 可选 | 当前未持有完整资源的节点数，可能含部分做种者 | 读取为 `leechers` |
| `warning message` | 字节串 | 可选 | 不阻止本次成功的警告信息 | 忽略 |
| `external ip` | 4 或 16 字节 | 可选 | 站点观察到的请求方公网 IP，二进制地址，不含端口，见 [BEP 24](https://www.bittorrent.org/beps/bep_0024.html) | 忽略 |
| `crypto_flags` | 字节串 | MSE 可选 | 与返回节点顺序对应的加密能力标志 | 忽略 |
| `iv` | 字节串 | BEP 8 可选 | 历史混淆扩展的初始化向量 | 忽略 |
| `i` / `n` | 各 32 位整数 | BEP 8 条件 | 混淆列表的起始索引 / 以端点对为单位的混淆序列长度，在该扩展的缓存分段模式下成对出现 | 忽略 |

**普通列表**中每个元素都是字典。

| 元素原键 | 类型 | 必填性 | 含义与当前行为 |
| --- | --- | --- | --- |
| `ip` | 字节串 | 必填 | 地址文本，基础规范允许 DNS 名称，内核只采纳数字 IPv4 或 IPv6 |
| `port` | 整数 | 必填 | 对端监听端口，内核忽略 0 端口 |
| `peer id` | 20 字节 | 基础定义包含，允许省略时可选 | 对端身份，注意与请求中的 `peer_id` 拼法不同。内核接受缺失 |

**紧凑列表**是连续的二进制端点，无数量前缀或 Peer ID。`peers` 每项 4 字节 IPv4 + 2 字节大端端口，`peers6` 每项 16 字节 IPv6 + 2 字节大端端口。总长必须是项宽的整数倍。

#### 2.2.4 失败响应 · Tracker → 客户端

| 字典原键 | 类型 | 必填性 | 中文含义 | 当前内核 |
| --- | --- | --- | --- | --- |
| `failure reason` | 字节串 | 协议失败必填 | 人类可读的失败原因，存在时无需提供成功字段 | 检测到该键即按拒绝处理 |
| `retry in` | 正整数或 `never` | 可选 | [BEP 31 草案](https://www.bittorrent.org/beps/bep_0031.html) 建议等待的**分钟数**，never 表示不再重试该查询 | 接受正整数、数字字节串或 never |

本实现只在失败字典中读取 `retry in`。有效分钟数用于安排本站下次通告，最长 7 天。缺失或无效时使用原有失败退避。`never` 仅停用当前会话中的该站点。数字重试间隔以秒记录，任务恢复仍按本地退避规则缩短失败等待时间。

HTTP 层也可能直接返回错误状态，此时不保证正文为 bencode。示例 `d8:intervali1800e5:peers0:e` 表示成功但没有候选，`d14:failure reason6:deniede` 表示拒绝。

[当前 HTTP 编解码](../src/bt/tracker/wire.rs)限制正文为 256 KiB，单次回复最多保留 1024 个候选。按 IP 与端口合并，明确身份冲突时拒绝该回复。

<a id="http-scrape"></a>

### 2.3 HTTP(S) Scrape

[BEP 48](https://www.bittorrent.org/beps/bep_0048.html) 规定将通告路径中的 `announce` 替换为 `scrape`，使用 GET，无请求正文。当前内核未实现 Scrape。

| 方向 | 原键或嵌套路径 | 类型与必填性 | 中文含义 |
| --- | --- | --- | --- |
| 请求 | `info_hash` | 每项 20 字节，可重复 | 每个键指定一份资源，多个值分别百分号编码。省略以请求全站统计是部分站点的额外约定，不保证支持 |
| 成功 | `files` | 字典，必填 | 键是原始 20 字节资源标识，值是该资源的统计字典，不能依赖返回顺序 |
| 成功 | `files[hash].complete` | 整数，基础字段 | 做种节点数 |
| 成功 | `files[hash].downloaded` | 整数，基础字段 | 历史累计完成次数，单位为次 |
| 成功 | `files[hash].incomplete` | 整数，基础字段 | 未完成节点数 |
| 成功 | `files[hash].downloaders` | 整数，BEP 21 扩展启用时必填 | 正在下载的节点数。incomplete 减 downloaders 为部分做种者数量 |
| 成功 | `files[hash].name` | 字节串，部分实现可选 | 资源名称，见[常见 Scrape 约定](https://wiki.theory.org/BitTorrentSpecification) |
| 失败 | `failure_reason` 或 `failure reason` | 字节串，失败时提供 | BEP 48 原文使用下划线，引用的 BEP 3 使用空格。注意保留收到的实际键名 |

<a id="udp-tracker"></a>

### 2.4 UDP Connect

[UDP Tracker 协议 BEP 15](https://www.bittorrent.org/beps/bep_0015.html) 使用二进制数据报。表中偏移从每个报文的第 0 字节开始。标为固定的字段都必须占位，即使其值为 0。客户端先取得连接凭据，再发送 Announce 或 Scrape。每次新请求产生事务号，对应响应原样回送。

#### 2.4.1 请求 · 客户端 → Tracker（16 字节）

| 偏移 | 字段 | 类型 | 必填性与含义 |
| ---: | --- | --- | --- |
| 0 | `protocol_id` | u64 | 固定协议常量 `0x41727101980` |
| 8 | `action` | u32 | 固定为 0，表示 Connect |
| 12 | `transaction_id` | u32 | 必填，本次连接请求的随机事务号 |

#### 2.4.2 成功响应 · Tracker → 客户端（至少 16 字节）

| 偏移 | 字段 | 类型 | 必填性与含义 |
| ---: | --- | --- | --- |
| 0 | `action` | u32 | 固定为 0 |
| 4 | `transaction_id` | u32 | 必填，与本次连接请求匹配 |
| 8 | `connection_id` | u64 | 必填，Tracker 签发的临时连接凭据，客户端后续请求原样携带 |

当前内核在同一轮中复用 UDP 套接字及远端地址，收到凭据后按 60 秒有效期使用。Connect 不携带资源标识，也没有 BEP 41 的 Announce 选项。

<a id="udp-announce"></a>

### 2.5 UDP Announce

#### 2.5.1 请求 · 客户端 → Tracker（98 字节固定部分 + 可选扩展）

| 偏移 | 字段 | 类型 | 必填性与中文含义 | 当前内核 |
| ---: | --- | --- | --- | --- |
| 0 | `connection_id` | u64 | 必填，Connect 响应中的凭据 | 原样回送 |
| 8 | `action` | u32 | 固定为 1，表示 Announce | 1 |
| 12 | `transaction_id` | u32 | 必填，本次通告的事务号 | 重新生成 |
| 16 | `info_hash` | 20 字节 | 必填，本次通告的资源标识 | V1 或截断的 V2 |
| 36 | `peer_id` | 20 字节 | 必填，客户端身份 | 发送 |
| 56 | `downloaded` | u64 | 必填，累计下载字节 | 发送 |
| 64 | `left` | u64 | 必填，整份资源剩余字节 | 发送 |
| 72 | `uploaded` | u64 | 必填，累计上传字节 | 发送 |
| 80 | `event` | u32 | 必填，周期通告也要写 0，见 2.1 | 0～3 |
| 84 | `ip` | u32 | 固定占位，0 表示使用来源地址。IPv6 请求中仍占 4 字节，应置 0 | 0 |
| 88 | `key` | u32 | 必填，会话键，同一会话的双栈通告宜一致 | 写入数值 |
| 92 | `num_want` | i32 | 固定占位，-1 使用站点默认值，0 不索取 | 停止 0，其他 50 |
| 96 | `port` | u16 | 必填，本机公布的 Peer 监听端口 | 发送 |
| 98 | `options` | 变长 | 可选，零个或多个 BEP 41 选项 | 支持 URLData |

#### 2.5.2 可选扩展区

[BEP 41](https://www.bittorrent.org/beps/bep_0041.html) 的选项按出现顺序连续排列，无独立的选项总数。偏移以下一个选项的起点为基准。

| 选项 | +0 类型 u8 | +1 长度 u8 | +2 数据 | 含义 |
| --- | --- | --- | --- | --- |
| `EndOfOptions` | 0 | 无 | 无 | 显式结束，余下字节不再解释为选项 |
| `NOP` | 1 | 无 | 无 | 空操作，仅占一个字节 |
| `URLData` | 2 | 本段长度 L | L 字节 | 携带路径与查询串，多段按顺序拼接，每段最多 255 字节 |

本实现只写入 URLData，整个请求最多 1200 字节。例如 `/announce` 编码为类型 2、长度 9 和 9 字节内容，完整数据报为 109 字节。

#### 2.5.3 成功响应 · Tracker → 客户端

| 偏移 | 字段 | 类型 | 必填性与中文含义 | 当前内核 |
| ---: | --- | --- | --- | --- |
| 0 | `action` | u32 | 固定为 1 | 校验 |
| 4 | `transaction_id` | u32 | 必填，对应 Announce 请求 | 校验 |
| 8 | `interval` | u32 | 必填，建议重询间隔，秒 | 限制在 60 秒～7 天 |
| 12 | `leechers` | u32 | 必填，当前未完成节点数 | 读取 |
| 16 | `seeders` | u32 | 必填，当前做种节点数 | 读取 |
| 20 | `peers` | 端点数组 | 零个或多个，实际长度由数据报推导 | 读取 |

每个端点由 `ip` 和 `port` 两个字段组成。令 i 为从 0 开始的端点序号，N 为端点数量。

| UDP 地址族 | ip 偏移与宽度 | port 偏移与宽度 | 报文总长 |
| --- | --- | --- | --- |
| IPv4 | `20 + 6i`，4 字节 | `24 + 6i`，u16 | `20 + 6N` |
| IPv6 | `20 + 18i`，16 字节 | `36 + 18i`，u16 | `20 + 18N` |

同一份 UDP 响应只使用一种地址族。正好 20 字节表示没有候选。`seeders + leechers` 是站点统计，不能用来推导 N。UDP 的固定响应没有 HTTP 中的 `min interval`、`tracker id` 或 `peers6` 独立键。

<a id="udp-scrape"></a>

### 2.6 UDP Scrape

当前内核未实现。本操作复用 Connect 签发的凭据，基础格式见 [BEP 15](https://www.bittorrent.org/beps/bep_0015.html)。N 为查询的资源数，i 从 0 开始。

#### 2.6.1 请求 · 客户端 → Tracker（16 + 20N 字节）

| 偏移 | 字段 | 类型 | 必填性与含义 |
| ---: | --- | --- | --- |
| 0 | `connection_id` | u64 | 必填，连接凭据 |
| 8 | `action` | u32 | 固定为 2，表示 Scrape |
| 12 | `transaction_id` | u32 | 必填，本次查询事务号 |
| 16 + 20i | `info_hash[i]` | 20 字节 | 每个查询资源一项，按顺序拼接，无计数前缀 |

#### 2.6.2 成功响应 · Tracker → 客户端（8 + 12N 字节）

| 偏移 | 字段 | 类型 | 必填性与含义 |
| ---: | --- | --- | --- |
| 0 | `action` | u32 | 固定为 2 |
| 4 | `transaction_id` | u32 | 必填，对应 Scrape 请求 |
| 8 + 12i | `seeders` | u32 | 每项必填，当前做种数 |
| 12 + 12i | `completed` | u32 | 每项必填，累计完成次数，对应 HTTP Scrape 的 downloaded |
| 16 + 12i | `leechers` | u32 | 每项必填，当前未完成数 |

响应不回传资源标识，必须按请求顺序匹配每组统计。基础格式没有 HTTP Scrape 的 name、downloaders 等独立扩展字段。

<a id="udp-error"></a>

### 2.7 UDP 通用错误响应 · Tracker → 客户端

Connect、Announce 和 Scrape 均可收到此报文。最小长度为 8 字节。

| 偏移 | 字段 | 类型 | 必填性与含义 |
| ---: | --- | --- | --- |
| 0 | `action` | u32 | 固定为 3，表示错误 |
| 4 | `transaction_id` | u32 | 必填，指向失败的原请求 |
| 8 | `message` | 剩余字节 | 错误说明，允许为空，不另带长度前缀 |

[当前 UDP 编解码](../src/bt/tracker/udp.rs)先匹配事务号，再将操作码 3 归为站点拒绝，不提取错误文本。超时表示未及时收到匹配的响应，没有对应的错误报文字段。

<a id="peer-wire"></a>

## 3. Peer 握手与正文消息

[BT 握手](../src/bt/connect.rs) 固定 68 字节，依次为 `19: u8`、`BitTorrent protocol` 的 19 个 ASCII 字节、`reserved[8]` 能力位、`info_hash[20]` 网络标识、`peer_id[20]` 对端身份。`reserved` 从 0 开始计数，`reserved[5] & 0x10` 表示 BEP 10 扩展协议能力。双方都设置 `reserved[7] & 0x04` 时独立启用 [BEP 6](https://www.bittorrent.org/beps/bep_0006.html)。握手通过后才进入消息流。

[wire::Event](../src/bt/wire.rs) 解码前先读 4 字节大端无符号长度 `n`，不含长度字段本身。`n > 0` 时再读 1 字节消息 ID 和 `n - 1` 字节负载。下表数字字段采用网络字节序，分片索引从 0 开始。

| ID | 内核事件 | ID 后的负载 | 收到时的含义 |
| --- | --- | --- | --- |
| 无 | `KeepAlive` | `n = 0` | 保活 |
| 0 / 1 | `Choke(true / false)` | 空 | 对端阻塞 / 允许我方请求 |
| 2 / 3 | `Interested(true / false)` | 空 | 对端需要 / 不再需要我方数据 |
| 4 | `Have(u32)` | `index` | 对端新增一个完整分片 |
| 5 | `Bitfield(Bits)` | 位图，首字节最高位为第 0 片 | 对端持有的分片集合 |
| 6 | `Request(Block)` | `index, begin, length` | 对端请求一个块 |
| 7 | `Piece(Block)` | `index, begin, bytes` | 块正文长 `n - 9`，正文另行读取 |
| 8 | `Cancel(Block)` | 同 Request | 取消块请求 |
| 13 | Suggest Piece | `index` | 识别并忽略，不更改选片顺序 |
| 14 / 15 | `HaveAll` / `HaveNone` | 空 | 代替初始位图，表示全部拥有或暂时为空 |
| 16 | `Reject(Block)` | 同 Request | 拒绝指定请求，适用于 Fast 和 BEP 52 |
| 17 | `AllowedFast(u32)` | `index` | 在 Choke 状态允许请求指定分片 |
| 20 | `Extended(u8, Vec<u8>)` | 扩展 ID 和扩展负载 | 见第 4 节 |
| 21 | `HashRequest(Query)` | `Query` | 请求 V2 哈希节点及证明 |
| 22 | `HashResponse(Query, Some(nodes))` | `Query` 后接若干 32 字节节点 | 返回 V2 哈希节点 |
| 23 | `HashResponse(Query, None)` | `Query` | 拒绝 V2 哈希请求 |

[Fast 授权](../src/bt/fast.rs) 只属于当前连接，最多保留 30 个不同编号。元数据到达前暂存，校验布局后过滤越界编号。复用连接时保留有效授权，重新拨号时清空。授权本身不能证明对端持有分片，领取时还要检查对端位图、本地选择和完成状态。每个 Peer 仍然一次只请求一个 Block。

Fast 连接收到 Choke 后保留已发送的请求，等 Piece、Reject 或超时。收到授权片的拒绝时移除相应授权，保留对端位图。上传方向不主动授予 Allowed Fast，收到不允许的块请求时回复 Reject。取消仍在排队的上传时回复 Reject，已开始发送的 Piece 在本地授权有效时写完。

```rust
struct Block {
    index: u32,   // 分片序号
    begin: u32,   // 片内起始字节偏移
    length: u32,  // 块字节数，通常上限 16 KiB
}

struct Query {
    root: [u8; 32], // 文件根哈希，源码类型为 Hash
    base: u32,      // 相对叶层的高度
    index: u32,     // 本层起始节点
    count: u32,     // 连续节点数
    proof: u32,     // 请求的祖先层数
}
```

[Query](../src/bt/proof.rs) 编码长 48 字节。收到一条 `Piece` 只说明收到一个块。整片通过校验后才能计入已验证进度。

<a id="extensions"></a>

## 4. 扩展消息与打洞

[扩展握手](../src/bt/extension.rs) 使用消息 ID 20、扩展 ID 0。字典 `m` 把扩展名映射到接收方指定的 ID。下表是本机公布的编号，发送时使用对端公布的编号。比如对端将 `ut_metadata` 映射到 7，发给它的请求就用 7。

| 本机编号 | 扩展 | 负载与中文含义 |
| --- | --- | --- |
| 1 | `ut_metadata` | `msg_type` 为 0 请求、1 数据、2 拒绝。`piece` 为元数据块序号。数据消息另带 `total_size` 元数据总字节数，字典后紧跟原始块 |
| 2 | [ut_pex](../src/bt/pex/wire.rs) | `added`、`dropped` 是新增和撤销的 IPv4 端点，`added6`、`dropped6` 为 IPv6。`added.f`、`added6.f` 为每个新增端点对应的标志字节 |
| 3 | [ut_holepunch](../src/bt/pex/punch/wire.rs) | `kind: u8` 消息类型、`family: u8` 地址族（0 为 IPv4、1 为 IPv6）、4 或 16 字节 IP、`port: u16` 端口，末尾为 `code: u32` |

### 4.1 元数据交换（BEP 9）

扩展握手中的 `metadata_size` 表示 bencode 编码的 `info` 字典总字节数。接收方按 16 KiB 分块请求，块序号从 0 开始，末块可以更短。这里的 `piece` 与正文分片编号相互独立。

| msg_type | Rust 结构 | 字典字段与后续数据 |
| --- | --- | --- |
| 0 | `Request(usize)` | `piece` 指定请求的块，字典后无正文 |
| 1 | `Data(usize, usize, &[u8])` | 依次是 `piece`、`total_size` 和紧跟字典的原始块字节 |
| 2 | `Reject(usize)` | `piece` 指定被拒绝的块，字典后无正文 |

例如请求第 0 块的字典为 `d8:msg_typei0e5:piecei0ee`。接收端拼接所有块，核对资源标识后才能使用其中的文件布局。本实现限制扩展负载最多 32 KiB，元数据消息字典最多 1 KiB。

### 4.2 对端交换（BEP 11）

`ut_pex` 用 bencode 字典发送地址变化。IPv4 端点由 4 字节 IP 和 2 字节端口组成，IPv6 端点由 16 字节 IP 和 2 字节端口组成。标志串与新增端点按位置一一对应，例如 `added.f[0]` 描述 `added` 的第一个端点。撤销引荐只代表发送方不再推荐该端点，其他来源仍可能提供相同地址。

### 4.3 A 通过 B 联系 C（BEP 55）

| kind | Rust 结构 | 消息中的地址 | 末尾 code |
| --- | --- | --- | --- |
| 0 | `Rendezvous(SocketAddr)` | A 希望连接的 C | 0 |
| 1 | `Connect(SocketAddr)` | 接收方要连接的另一端 | 0 |
| 2 | `Error(SocketAddr, u32)` | 原请求中的目标端点 | 非零错误码 |

本实现发送时始终写入 4 字节 `code`，接收时也接受前两种消息省略零码。

1. A 已连接 B，B 也已连接 C。A 向 B 发送 `Rendezvous(C)`，请求 B 协调。
2. B 向 A 发送 `Connect(C)`，向 C 发送 `Connect(A)`。若无法协调，可向 A 回复 `Error(C, code)`，其中错误码非零。
3. A 和 C 分别向对方尝试 µTP 建连，然后进行 BT 握手。B 不转发正文，也无法仅凭两次通知写出确认双方成功。
