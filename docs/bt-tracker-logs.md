# Tracker 收发报文日志设计

本文规划协议调试输出，尚未接入运行时。每次实际发送或接收一条报文就记录一条 DEBUG 日志。示例采用文档专用 IP 和虚构标识。通过下表可从日志直接查到对应字段。

| 报文 | 发送方向 | 日志样例和中文释义 | 协议结构 |
| --- | --- | --- | --- |
| UDP Connect | 客户端 → Tracker → 客户端 | [请求与响应](#connect) | [连接报文](bt-protocol.md#udp-tracker) |
| UDP Announce | 客户端 → Tracker → 客户端 | [请求与响应](#announce) | [通告报文](bt-protocol.md#udp-announce) |
| UDP Error | Tracker → 客户端 | [错误响应](#error) | [错误报文](bt-protocol.md#udp-error) |
| HTTP(S) Announce | 客户端 → Tracker → 客户端 | [GET 与响应字典](#http) | [HTTP 字段](bt-protocol.md#http-tracker) |

## 1. 一行如何读

```text
时间 方向 协议.操作.报文类型 src=发送地址 dst=接收地址 tracker=站点 task=任务 swarm=版本 exchange=本次交换 | 协议字段
```

| 公共字段 | 中文含义 |
| --- | --- |
| 时间 | 带时区的毫秒时间，以下连续示例简写为本地时分秒和毫秒 |
| `TX` / `RX` | 本机发出 / 本机收到。`src → dst` 永远按实际数据流方向排列 |
| `src` / `dst` | 套接字实际使用的源、目标 IP 和端口。IPv6 写成 `[地址]:端口`。客户端端口取自本地套接字，不能用监听端口代替 |
| `tracker` | 配置中的站点主机和端口。域名解析出多个 IP 时靠此字段识别同一站点，靠 src 或 dst 区分实际服务器 |
| `task` / `swarm` | 任务实例标识 / 本次通告使用的 v1 或 v2 网络 |
| `exchange` | 本机分配的关联编号。一次 UDP Connect 及随后使用该凭据的 Announce 共用编号，新的地址尝试或重新获取凭据时换号。HTTP 每次 GET 独立编号 |
| `bytes` | UDP 数据报负载字节数，不含 UDP 和 IP 首部 |
| `elapsed_ms` | 从首次发送对应请求到接收响应的毫秒数。Connect 和 Announce 分开计算 |

竖线左侧为本地上下文，右侧为实际协议字段的解码值。整数按十进制显示，固定协议常量和 64 位连接凭据使用十六进制。二进制身份字段按字节转十六进制，20 字节对应 40 个十六进制字符。数组保留原始顺序及重复项。报文没有的可选字段直接省略。

<a id="connect"></a>

## 2. UDP Connect 取得连接凭据

```text
15:00:00.000 TX udp.connect.request src=192.0.2.10:53001 dst=198.51.100.20:6969 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 bytes=16 | protocol_id=0x41727101980 action=0 transaction_id=1001
15:00:00.026 RX udp.connect.response src=198.51.100.20:6969 dst=192.0.2.10:53001 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 bytes=16 elapsed_ms=26 | action=0 transaction_id=1001 connection_id=0x0123456789abcdef
```

| 协议字段 | 请求 | 响应 | 类型与中文含义 |
| --- | --- | --- | --- |
| `protocol_id` | 有 | 无 | u64，固定协议标识，首次请求还没有站点签发的连接凭据 |
| `action` | 0 | 0 | u32，0 表示 Connect |
| `transaction_id` | 1001 | 1001 | u32，客户端生成的事务号，站点原样返回，用于匹配这一次请求 |
| `connection_id` | 无 | 有 | u64，站点签发的临时连接凭据，下一条 Announce 请求必须携带 |

本例向 `198.51.100.20:6969` 发送，26 毫秒后从同一端点收到响应。此时尚未取得任何 Peer 地址。

<a id="announce"></a>

## 3. UDP Announce 通告与获取 Peer

### 3.1 请求

```text
15:00:00.027 TX udp.announce.request src=192.0.2.10:53001 dst=198.51.100.20:6969 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 bytes=109 | connection_id=0x0123456789abcdef action=1 transaction_id=1002 info_hash=00112233445566778899aabbccddeeff00112233 peer_id=2d5154303030312d313233343536373839303132 downloaded=1048576 left=3145728 uploaded=524288 event=2 ip=0 key=12345678 num_want=50 port=6881 options=[{type:2,length:9,data:"/announce"}]
```

| 协议字段 | 类型 | 中文含义 |
| --- | --- | --- |
| `connection_id` | u64 | 上一次 Connect 响应中的凭据。本例沿用相同的套接字和远端 |
| `action` | u32 | 1 表示 Announce |
| `transaction_id` | u32 | 新请求使用新的事务号 1002。只复用 Connect 的连接凭据 |
| `info_hash` | 20 字节 | 资源标识，V1 为完整标识，V2 取前 20 字节 |
| `peer_id` | 20 字节 | 发起通告的客户端身份 |
| `downloaded` / `left` / `uploaded` | 各 u64 | 已下载、整份资源剩余、已上传的字节数 |
| `event` | u32 | 0 周期通告，1 完成，2 开始，3 停止，详见[事件对照表](bt-protocol.md#tracker-events) |
| `ip` | u32 | 客户端声明的 IPv4 地址，0 表示由 Tracker 判断来源地址 |
| `key` | u32 | 客户端会话键，区别于站点颁发的 connection_id |
| `num_want` | i32 | 期望返回的节点数，-1 使用站点默认值，0 不索取节点 |
| `port` | u16 | 对外公布的 Peer 监听端口 6881，与本次请求的源端口 53001 用途不同 |
| `options` | 可变长 | 扩展列表。`type` 为类型，0 结束、1 空操作、2 URLData。类型 2 的 `length` 是本段字节数，`data` 为路径及查询数据 |

本例长度为 98 字节固定字段 + 2 字节扩展头 + 9 字节路径。

### 3.2 响应

```text
15:00:00.067 RX udp.announce.response src=198.51.100.20:6969 dst=192.0.2.10:53001 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 bytes=32 elapsed_ms=40 | action=1 transaction_id=1002 interval=1800 leechers=6 seeders=32 peers=["203.0.113.7:6881","203.0.113.8:51413"]
```

| 协议字段 | 类型 | 中文含义 |
| --- | --- | --- |
| `action` / `transaction_id` | 各 u32 | 操作码 1 和请求中相同的事务号 1002 |
| `interval` | u32 | 站点建议下次通告的间隔秒数，保留原值 |
| `leechers` / `seeders` | 各 u32 | 站点统计的未完成节点数 / 做种节点数 |
| `peers` | 紧凑端点列表 | 实际返回的候选。IPv4 每项 6 字节，IPv6 每项 18 字节。无候选时输出 `[]` |

本例收到 20 字节固定头和两个 IPv4 端点。消息发送者是 `198.51.100.20:6969`。`203.0.113.7:6881` 和 `203.0.113.8:51413` 是它推荐的节点，不能据此判定已与这两个节点建立连接。

<a id="error"></a>

## 4. UDP 错误响应与超时

以下是第 3 节请求的两种替代结果。

```text
15:00:00.067 RX udp.error.response src=198.51.100.20:6969 dst=192.0.2.10:53001 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 bytes=29 elapsed_ms=40 | action=3 transaction_id=1002 message="invalid connection id"
15:00:15.027 LOCAL udp.announce.timeout local=192.0.2.10:53001 remote=198.51.100.20:6969 tracker=bt.example:6969 task=42 swarm=v1 exchange=81 transaction_id=1002 elapsed_ms=15000
```

- `action=3` 表示站点返回错误。`transaction_id` 指向出错的 Connect 或 Announce 请求。`message` 是响应剩余字节解码出的错误说明。
- `LOCAL` 表示本机事件。超时时没有收到响应，使用 `local` 和 `remote` 表示等待双方，不虚构 RX 报文。重传时逐次输出 TX，保留原事务号。
- 收到事务号不匹配的包仍按实际来源记录 RX，在竖线左侧增加 `matched=false`。无法归属的报文省略 task、swarm 和 exchange，避免误关联当前请求。

<a id="http"></a>

## 5. HTTP(S) Announce

HTTP 和 HTTPS 直接发起 GET，没有 UDP Connect 报文。记录应用层解码结果。相同站点的并发请求按 exchange 区分。

### 5.1 请求

```text
15:01:00.000 TX https.announce.request src=192.0.2.10:53120 dst=198.51.100.21:443 tracker=web.example:443 task=42 swarm=v1 exchange=82 | method=GET path="/announce" info_hash=00112233445566778899aabbccddeeff00112233 peer_id=2d5154303030312d313233343536373839303132 port=6881 uploaded=524288 downloaded=1048576 left=3145728 compact=1 numwant=50 key=00bc614e event=started
```

| 字段 | 中文含义 |
| --- | --- |
| `method` / `path` | HTTP 请求方法和目标路径，查询字段单独显示 |
| `info_hash` / `peer_id` | 与 [UDP 请求](#announce) 相同的资源标识和客户端身份，按百分号解码后的字节展示 |
| `port` / `uploaded` / `downloaded` / `left` | 公布的监听端口、已上传字节、已下载字节、整份资源剩余字节 |
| `compact` / `numwant` | 1 请求紧凑地址，numwant 对应 UDP 的 num_want |
| `key` | 客户端会话键，保留 HTTP 中的十六进制文本 |
| `event` | started 开始、completed 完成、stopped 停止。周期请求省略此键 |
| `trackerid` | 可选，原站点上次返回的 `tracker id`，按字节编码回送 |
| `ip` / `no_peer_id` | 可选，声明来源 IP / 请求不附带 Peer 身份，仅在实际发送时展示 |

### 5.2 成功与失败响应

```text
15:01:00.084 RX https.announce.response src=198.51.100.21:443 dst=192.0.2.10:53120 tracker=web.example:443 task=42 swarm=v1 exchange=82 elapsed_ms=84 | status=200 interval=1800 min_interval=300 tracker_id="site-7" complete=32 incomplete=6 peers=["203.0.113.7:6881"] peers6=["[2001:db8::7]:51413"]
15:02:00.050 RX https.announce.response src=198.51.100.21:443 dst=192.0.2.10:53121 tracker=web.example:443 task=42 swarm=v1 exchange=83 elapsed_ms=50 | status=200 failure_reason="unregistered torrent"
15:03:00.010 RX https.announce.response src=198.51.100.21:443 dst=192.0.2.10:53122 tracker=web.example:443 task=42 swarm=v1 exchange=84 elapsed_ms=10 | status=403
```

| 日志字段 | HTTP 或 bencode 原字段 | 中文含义 |
| --- | --- | --- |
| `status` | HTTP 状态码 | 200 仍可能包含协议层失败。403 表示 HTTP 层拒绝 |
| `interval` / `min_interval` | `interval` / `min interval` | 建议重询间隔 / 最小重询间隔，单位秒 |
| `tracker_id` | `tracker id` | 站点签发的标识，下次请求使用 trackerid |
| `complete` / `incomplete` | 同名 | 当前做种数 / 未完成节点数 |
| `peers` / `peers6` | 同名 | IPv4 紧凑列表或普通字典列表 / IPv6 紧凑列表 |
| `warning_message` | `warning message` | 站点警告，可与成功结果同时出现 |
| `failure_reason` | `failure reason` | 站点拒绝通告的原因，不要求同时存在成功字段 |

普通字典列表保留每项的 `ip` 地址、`port` 端口和可选 `peer_id`（原字段 `peer id`），例如 `peers=[{ip:"203.0.113.7",port:6881,peer_id:"2d5154303030312d313233343536373839303132"}]`。

## 6. 打印边界

- 仅在显式开启报文调试时输出。示例为完整格式，包含端点和会话标识，分享前应脱敏。认证参数、Cookie、私有站点路径中的 passkey 始终遮盖。
- 在地址去重、Peer 筛选、调整 interval 之前记录响应。大列表截断时在公共字段增加 `peer_count` 原始条数和 `omitted` 省略条数，避免把展示数量当成响应数量。
- 对端文本转义换行和控制字符。遇到不可解码的响应仅打印已确认字段，附 `decode_error` 解析失败原因，不补造零值。
