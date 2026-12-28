# 多协议通信设计与实施计划

**状态**　设计评审稿。基线为 `download-kernel` 的 `5815fa0`。第一阶段已在隔离副本验证。文中后续接口、调度变化和时间参数均为提案。应用已切换到[任务级资源配额](connection-budget.md)，当前数值、调度和恢复行为以该文及实现为准。

**决策**　调度器只提交业务操作。协议适配器把同一种业务的不同线路转换成相同结果。网络层负责授权和资源校验。接收侧由持有读取权的协议驱动解帧，按请求、主动事件或正文流交付。先迁移 Tracker 与 Peer，复用 HTTP 和 DHT 现有实现。保持 API 5、FFI、数据库、UI、ED2K/Kad 行为以及默认额度不变。

**任务内存边界**　以 [运行时结构与字段定义](runtime-model.md) 为准。任务信息、恢复数据、元数据按职责保存。应用暂停时清理本轮驱动和资源，继续时重新加载。

**本轮审查**　7.3～7.4 说明收包时钟、每次新请求的 10 秒保护期与统一回收。7.5 列出精简后的运行时上下文字段。第 11 节 C3～C12 覆盖竞态及结算。

**评审路线**　先读 1～3 节看控制权和消息边界，4～6 节跟踪完整请求，7～9 节核对异常和资源，10～11 节用于拆分开发任务和验收。

## 1. 先分清任务、发现和传输

- HTTP 文件是独立任务。HTTP(S) 也能传输一次 Tracker 通告，这条路径不创建文件任务，不跟随文件下载的重定向策略。
- BT 是任务。Tracker、DHT、PEX 是任务的来源。DHT 走 UDP KRPC，PEX 复用已授权的 Peer 会话。显式 Peer 也经过来源授权。私有种子保持原有单站授权和来源限制。
- TCP 与 µTP 提供可靠字节流。UDP 提供数据报。HTTPS 在 HTTP 之下增加 TLS。底层可共享执行能力，编解码和成功条件随协议而变。

```mermaid
flowchart TD
  UI["Flutter 命令"] --> M["原生管理层 · 校验输入 / 创建实例"]
  M --> R["Runtime · 运行资格与暂停意图"]
  R --> H["HTTP 文件任务"]
  R --> B["BT 任务"]
  R --> E["ED2K 任务 · 维持现状"]
  B --> D["发现会话"]
  D --> T["Tracker Session"]
  D --> K["DHT 查询"]
  D --> X["PEX / 显式来源"]
  T --> A["HTTP(S) 或 UDP 通告"]
  A --> C["合并有效来源与候选"]
  K --> C
  X --> C
  C --> P["Peers · 按时刻和优先级调度"]
  P --> Q["Connector · TCP / µTP"]
  Q --> S["Peer Session · 元数据、控制帧、正文"]
  S -->|新增授权来源| X
  S -->|校验后的元数据| L["绑定文件布局或等待选择"]
  L --> B
  S -->|文件块| W["窗口、写入、校验与提交"]
  H -->|HTTP Range 正文| W
  W --> V["任务视图和变化游标"]
  V -->|唤醒后拉取变化| UI
  N["Network · 最终准入、取消、资源归还"] -.-> A
  N -.-> K
  N -.-> Q
  N -.-> H
```

虚线表示共用的准入约束。只有实际收发驱动可以操作套接字。连接状态也能独立唤醒界面，新增已校验字节必须以提交结果为准。图中没有按包调用 SQLite 或 Flutter 的路径。

## 2. 可直接分配给开发者的模块边界

| 决策 | 唯一负责者 | 输入与输出 | 约束 |
|---|---|---|---|
| 哪个实例允许运行 | [Runtime](../src/runtime/dispatch.rs)、[任务作业](../src/runtime/jobs.rs) | 任务意图 → 活跃驱动 | 暂停、删除、恢复仍由控制器串行化 |
| 哪个站到期、发送哪个事件 | [Tracker Session](../src/bt/tracker/session.rs) | 站点队列 → Announce、Outcome → Report | 单会话串行合并，保留 Started、Completed、Stopped 的顺序 |
| 怎样访问一个站点 | [单站请求](../src/bt/tracker/scheduler.rs) | Discovery、URL、Announce → Result<Response> | 管一次 DNS 和多地址迭代，持有许可，适配器不另做 DNS 解析或扩权 |
| 单地址如何通信 | 拟新增 `src/bt/tracker/exchange.rs` | Endpoint、Attempt、Announce → Result<Response> | HTTP(S) 走控制请求，UDP 走 BEP 15。此层不操作候选池 |
| 合并来源、选下一个 Peer | [Live](../src/bt/discovery/session/live.rs)、[Peers](../src/runtime/bittorrent/peers.rs) | 受限 Peer → 到期候选 → 单次结算 | 任务内以寻址版本和规范地址去重，不因为换 TCP/µTP 重复记账 |
| 选择 Peer 路径 | 拟新增 `src/runtime/bittorrent/peers/connector.rs` | 受权 Peer、模式、网络代次 → Outcome | 协议回退、邀请和双栈端口选择归此处。保留连接驱动原有 Future 生命周期 |
| 对端消息如何处理 | [BT Reader](../src/bt/wire.rs)、[BT 会话](../src/bt/session.rs) | 字节 → Event → 控制动作或正文读取 | Codec 只识别边界与合法性。业务状态由会话修改 |
| 允许建立哪些连接 | [Network](../src/network/mod.rs)、[Planner](../src/network/planner.rs)、[Capacity](../src/network/capacity.rs) | 源授权、许可、代次、地址 → 拨号或等待 | 网络锁内做同步准入，锁外等待 I/O。只有这里扣除实际连接和拨号额度 |
| 哪个数据可以对外发布 | [任务控制器](../src/controller/management.rs)、[存储](../src/storage/schema.sql)、[管理事件](../native/src/api/changes.rs) | 已提交状态、变更集合 → 列表摘要或详情 | 不新增协议级 UI 事件和持久化计数 |

这里的 Factory 是一个构造函数，Dispatcher 可以是会话中的一次 `match`，Handler 可以是处理分支。保持当前的枚举、借用、Future 和受限窗口，无需加入通用注册中心、全局消息总线或每连接一个线程。

## 3. 同一生命周期，三类消息契约

**约定**　以下操作描述资源的生命周期。只有持有会话的适配器实现 `connect`，见 7.4。一次性请求和共享端口查询不要求实现空方法。`open` 准备本层的通信资源，`send` 只保证本地约定的写入完成，`receive` 由唯一读取者驱动，`close` 结束使用权，`cancel` 表示撤销。对一次请求的使用者可将这些步骤折叠进 `request` 或 `exchange`。长连接可以边读边写。禁止用同一个 `&mut Connection` 的等待接收阻塞所有发送。

| 形态 | 谁拥有读取权 | 关联与交付 | 结束条件 |
|---|---|---|---|
| 单次请求 | HTTP Tracker 的控制请求，或单个 UDP Tracker 的交换循环 | 直接返回 Result。UDP 校验远端与事务 | 结果、拒绝、超时或撤销后销毁本次交换 |
| 多个请求共享端口 | DHT 节点的一个监听循环 | 按事务号和端点校验后通过 oneshot 交给原请求 | 每个事务独立清除，节点关闭时才释放端口 |
| 双向会话与正文流 | Peer 的 Reader，或 HTTP Wire 的正文驱动 | 控制帧直接分发，正文按块匹配并流式写入 | 帧边界、HTTP 正文结束、会话撤销或断连各有独立语义 |

### 3.1 统一操作在现有代码中的落点

| 实现 | open 达成的条件 | send / receive | close 的对象 |
|---|---|---|---|
| HTTP 文件 | [Client::open](../src/http/connect.rs) 建立经过授权的传输和协商结果 | [Wire::request、available、read_into](../src/http/exchange.rs) | 释放本响应和相应的驱动、租约。不要假定当前 H2 已经跨任务复用 |
| HTTP(S) Tracker | 已授权的地址，必要时完成 TLS 和主机名验证 | [control_get](../src/http/wire.rs) 写 GET，读受限 HTTP/1.1 响应 | 本次控制交换独占的通道 |
| UDP Tracker | 本地 bind，关联远端。拿到有效 Connection ID 后方可通告 | [udp::send](../src/bt/tracker/udp.rs) 在同一套接字上完成 Connect 和 Announce | 本轮本地址的套接字和 ID。不把 bind 成功记为可用 |
| DHT | [节点](../src/bt/dht/rpc.rs)已绑定，当前任务取得查询权限 | query → 共享监听 → 匹配事务 | 一条查询只移除自己的等待项 |
| BT TCP / µTP | [连接驱动](../src/bt/connect.rs)完成传输协商、身份和授权验证 | [Stream::into_split](../src/network/direct/stream.rs) 后，Reader 解帧、Writer 串行写完整帧 | 会话及其通道。共享 µTP 注册由端口所有者控制 |

**三种成功不能混用。** 套接字就绪只证明可以尝试通信。HTTP 200、UDP Connect 回包或 TCP 建连也不足以证明业务成功。Tracker 需要合法的通告应答，Peer 需要匹配的握手，交付还要验证元数据或完整分片。

### 3.2 如何从统一调用落到实现

| 上层要做的事 | 实际入口 | 编码 → 解码 | 唤醒谁 |
|---|---|---|---|
| 向站点通告 | `Request::run(lease, message)` | `Announce::http` → `Reply::parse` 或 UDP 报文 → `Reply` | 原站点 Future 直接完成，Session 按完成顺序读出 |
| 查询 DHT | `request(round, addr, expected, method)` | `wire::query` → `wire::parse` | 通过事务表只唤醒一个 oneshot |
| 发送 BT 请求并响应消息 | 会话的 Writer 与 `Reader::next` | 帧头及有效载荷 → `Event` | Reader 由当前会话持有，控制帧可先于之前的 Piece 到达 |
| 下载指定字节段 | `Wire::request`，然后 `read_into` | 范围与验证器 → 响应头、Framing 和正文 | 当前 HTTP 响应持有读取权，窗口可用后继续读取 |

这些方法共享生命周期，各自以 Rust 类型约束能发送和接收的消息。借用的协议适配器在一次调用内完成开关通道。双向连接用 `into_split` 拆分读取与写入。可共享端口由唯一接收循环分发。这样调用者不必在每条消息前判断底层协议，也无需一个能对任意 URL 发送任意字节的公共接口。

### 3.3 所有权和并发

- 每个任务驱动是调度状态的单写者。站点请求捕获事件、left、站点索引和许可快照，完成后由所属会话合并。不得用当前任务状态重新推测当时发出的事件。
- 一条流只有一个读游标。读帧 Future 跨调度选择保留，避免另一分支胜出后丢失已读前缀。写端串行提交一帧的头和正文。部分写入后被强制取消，若无法恢复帧边界，关闭该流。
- 跨 await 传递局部借用或拥有的快照。资源管理器和统计对象的同步锁内不等待网络、磁盘或第三方回调。请求内不再启动脱离父级管理的任务。
- 网络切换将旧代次结果作废。接收数据、提交候选、改变任务状态前检查对应授权。取消与结果同时就绪时优先撤销。已提交的有效数据保留。

## 4. Tracker 从选站到发现 Peer

### 4.1 第一阶段的接口边界

[现有统一消息](../src/bt/tracker/mod.rs)已经提供 `Announce`、`Response::Accepted(Reply)` 和 `Response::Rejected(Retry)`。沿用这些类型，保留站点 ID、建议间隔、最短间隔、拒绝重试要求和 V1/V2 语义。协议适配仅新增一个模块。下方是原型中的关键签名，省略函数体。

```rust
// tracker::scheduler，持有 Discovery，负责取消和地址轮换
async fn run(self, lease: Discovery, message: Announce) -> Result<Response>;

// tracker::exchange，借用本次请求的 URL 与 TLS 配置
enum Endpoint<'a> {
    Http { url: &'a Url, tls: &'a TlsConnector, id: Option<&'a [u8]> },
    Udp(&'a Url),
}
struct Attempt<'a> {
    addr: SocketAddr,
    budget: &'a Bandwidth,
    cancel: &'a CancellationToken,
    meter: &'a Meter,
    timeout: Duration, // P1 沿用单地址时限，P2 改为绝对截止时间
}
impl<'a> Endpoint<'a> {
    fn for_site(url: &'a Url, tls: &'a TlsConnector, id: Option<&'a [u8]>) -> Result<Self>;
    async fn exchange(&self, msg: &Announce, a: Attempt<'_>) -> Result<Response>;
}
```

`for_site` 每次单站请求执行一次，HTTP 和 HTTPS 使用同一适配器。未知 scheme 在打开套接字前返回 `Untrusted`。地址循环只构造 Attempt。适配器拿不到 EngineHandle、任务表或候选池。它借用当前许可的取消信号，请求 Future 终止时内部 I/O 和借用先退出。

### 4.2 一次通告的时序

```mermaid
sequenceDiagram
  participant S as Tracker Session
  participant N as Network
  participant R as 单站 Request
  participant A as Endpoint
  participant W as 远端站点
  participant P as Live 与 Peers
  S->>N: discover(task, phase, limit)
  alt 名额不足
    N-->>S: Capacity
    S->>S: 保留到期项，等待容量或重试时刻
  else 持有 Discovery
    N-->>S: lease 与网络代次
    S->>R: run(lease, announce)
    R->>R: 复核站点策略、选择 Endpoint、解析一次 DNS
    loop 仍有受权地址且预算未到期
      R->>N: lease.dial(已复核地址)
      N-->>R: 通过地址和速率校验
      R->>A: exchange(message, attempt)
      A->>W: 编码并完成协议交互
      W-->>A: 协议应答
      A-->>R: 已解码的 Response 或错误
      R->>R: 成功或终止错误立即退出循环
    end
    R->>N: 结束交换并 Drop Discovery
    R-->>S: Outcome 保留发起时的上下文
    S->>S: finish 校验代次、更新站点与下一次时刻
    S-->>P: 来源发生变化，刷新合法候选
  end
```

1. `Session::start_due` 在获得许可后才移除队首，保存 `index/event/left/limit`，将 Future 放入已有 Flights。会话等待的截止时间可以约束一次 `next` 调用，不能把下次常规通告的间隔误当成网络请求耗时。
2. [Request::contact](../src/bt/tracker/scheduler.rs) 先验证 URL 和站点授权，再检查拨号窗口，解析一次 DNS。每个地址都必须通过策略和原子准入。使用授权后的 IP 建连，保留原域名供 Host 和 TLS 校验。禁止适配器重新解析 URL 绕过检查。
3. **HTTP(S)**　`Announce::http` 生成查询参数。控制通道限制字节数和合法响应，禁止重定向、压缩及意外范围。先解析 HTTP 边界，再用 [Reply::parse](../src/bt/tracker/wire.rs) 解析 Bencode。HTTP 200 仍可携带站点拒绝。Tracker ID 只返给原站点和对应寻址版本。
4. **UDP**　[udp::send](../src/bt/tracker/udp.rs) 绑定同地址族端口并关联远端，发送 Connect，验证事务与动作，读取 Connection ID。随后同一套接字发送 Announce，用新事务号验证对应回复。错误动作按拒绝处理，迟到或不匹配包计入流量并丢弃，不延长等待。ID 只在本轮、本地址内有效。
5. 地址级 I/O 错误或超时才尝试下一授权地址。已解码的成功、拒绝或畸形响应直接交回上层。无可用地址时按已有错误优先级返回。多地址最多结算一个站点结果。本地没有获得名额不算远端失败。
6. `Session::wait / finish` 在所属会话内消费完成结果。校验任务状态与授权，过滤自身、重复和不允许的地址，处理站点 retry、interval 和最短间隔。候选仍带来源授权。私有来源被替换时撤销旧授权，不能把旧结果合入新会话。
7. `Live::changed → peers.refresh` 合入 Tracker、DHT、PEX 和显式端点。一个来源被撤销只移除该授权，其他独立有效来源仍可保留。同一站点不因界面刷新或一个 Peer 退出而重新发送请求。

**核对实例**　HTTP 与 UDP 同时返回同一 V1 端点。两个站点分别更新健康与下一次时刻，任务内只产生一个可拨候选。若 HTTP 站点先失效，只要 UDP 来源仍有效，候选继续参与调度。每次实际拨号前仍需复核来源和代次。

## 5. Peer 从候选到可验证交付

### 5.1 连接策略

在 `peers/connector.rs` 中提取现有 TCP、µTP、TCP 优先策略。把驱动中选择策略的分支移动到构造函数。保留原 Rust 类型和调用范围。

```rust
type Outcome = Result<Option<Metadata>, BtError>;

impl Connector {
    async fn prepare(config: &BtConfig, h: &EngineHandle) -> Result<Self, BtError>;
    async fn run(&self, peer: &Peer, invited: bool, resolving: bool,
                 config: Config, deadline: Instant, epoch: u64) -> Outcome;
}
```

`prepare` 每次活跃驱动建立时执行，按配置复用 [BtUtp](../src/runtime/bittorrent/ports.rs)。`run` 驱动一次逻辑候选直至结束。元数据模式的 `Ok(Some(metadata))` 表示拿到了元数据。正文模式的 `Ok(None)` 是会话结束，不能据此推导交付。握手和有效交付仍通过原 Activity 单独记录。调度器不能多接管一次 socket 或第二个读取循环。

| 输入 | 动作 | 禁止行为 |
|---|---|---|
| 普通 TCP 优先候选 | TCP 先行。拒绝、超时或网络不可达且授权仍有效时，再试同地址族 µTP | 不并发创建两个下载会话，不在身份失败或本地容量不足时回退 |
| 仅 µTP 或仅 TCP | 保持配置的路径和端点初始化时机 | 不擅自增加备用协议 |
| 有效打洞邀请 | 按既有时限和端口授权走专用路径。到执行时再校验 | 过期邀请不能让冷却中的直连提前 |
| 元数据获取 | 继续按已有元数据许可竞争，先取得合法元数据者结束本轮 | 不把 BT 握手完成当作哈希校验通过，不新增发现来源授权 |
| 已有入站连接 | 继续由 [入站驱动](../src/runtime/inbound.rs) 绑定来源并计费，接入相同会话处理 | 不向已接受的入站 socket 再发起出站连接 |

### 5.2 接收、解帧和回写

```mermaid
sequenceDiagram
  participant P as Peers
  participant C as Connector 与 Network
  participant S as Peer Session
  participant W as 远端 Peer
  participant F as 文件与提交
  participant M as 管理事件
  P->>C: 选择到期 Peer，复核来源并申请通道
  C->>W: 选择路径，执行传输和 BT 握手
  C->>S: 验证身份后交给唯一会话驱动
  W-->>S: Bitfield / Have / Unchoke
  S->>S: 选择缺失块，取得请求与磁盘窗口
  S->>W: Request(index, begin, length)
  W-->>S: Piece 头，随后是正文
  S->>S: 匹配在途块，按窗口和令牌读取
  S->>F: 分块写入，整片就绪后校验
  alt 校验并提交成功
    F-->>S: 已验证
    S->>M: 发布变化，继续下一块或收尾
  else 校验失败
    F-->>S: 继承块重试、完整性错误或存储错误
    S->>S: 按既有规则保留或退回工作
  end
  S-->>C: 会话退出，释放或等待底层关闭
  C-->>P: 单个 Outcome，结算一次
```

**接收循环的具体职责**

| 接收内容 | 解码、匹配和操作 |
|---|---|
| TCP 半帧、连续帧 | [Reader::next](../src/bt/wire.rs) 先读四字节长度，再按类型与元数据校验。零长度为 KeepAlive，帧首 EOF 与帧中断开分开处理。保留当前读进度，按声明边界消费，禁止按一次 read 当一条消息 |
| Have、Bitfield、Choke、Interested | [会话 drive](../src/bt/session.rs) 直接匹配 Event，更新可用片或请求状态。控制帧不刷新分片有效进度 |
| Request、Cancel、扩展消息 | 转入上传窗口或已协商的扩展处理。PEX 只影响来源。元数据先验证内容身份和必要片层，随后绑定现有布局或进入 AwaitingLayout。用户尚未选择时不得写正文 |
| Piece | Reader 返回 `Event::Piece(Block)`，正文仍在流上。按会话、片号、偏移和长度匹配所请求的区间。已失效的块按现有边界限时丢弃或关闭。越界和非法帧不能交给存储 |
| 正文 | `receive → read_body` 按获批带宽与磁盘窗口读取，禁止将整个文件装进 Message。消费完整正文后才能解析下一帧。慢盘必须限制继续读入，不能无限排队 |
| 提交 | `commit → verify_holding` 完成整片验证和断点提交后才发布已验证进度。继承块校验失败按既有 `retry_inherited` 路径处理。磁盘失败与远端网络失败分开结算 |

**对照例**　一次读取只有 Piece 长度头的前两字节。此时调度器取得上传名额，读 Future 仍保留。后续收到其余头部、16 KiB 正文和下一条 Have 的开头。Reader 只消费当前帧头。会话精确取得匹配区间，正文读取器只消费这 16 KiB。下次解帧从 Have 继续。若断在正文中间，释放未完成请求窗口，按已有 [分片接力规则](bt-parts.md) 保留可用完整块。禁止把接收过的半块计入已验证进度。

## 6. DHT、HTTP 文件与管理端回路

### 6.1 共享 UDP 上的事务

沿用 [DHT RPC](../src/bt/dht/rpc.rs) 和 [KRPC 解码](../src/bt/dht/wire.rs)。这里已有请求复用需求。独占的 UDP Tracker 继续用局部事务，无需加入 DHT 的等待表。

1. [查询驱动](../src/bt/dht/search.rs) 从受信引导或路由表选择下一批节点。私有任务不能启动此查询。当前搜索并行度为 3，每轮最多 32 次查询，待选节点上限 128。
2. 校验目标和网络代次，取得 `round.query` 许可。生成当前表中唯一的事务号，创建 oneshot，将目标、预期身份和发送端插入 Pending **之后**才发送，避免极速回复先于登记。现有 RPC 表独立限制为 32 项。
3. 发送成功后开始远端应答等待。节点唯一监听循环读取数据报，计量并校验来源，解出事务号和消息类型。入站查询走独立应答分支。返回包须匹配地址、事务号以及可用的预期节点身份。错源、重复包不能完成别的请求。
4. 匹配后从 Pending 取走一次性发送端并唤醒调用者。返回前再次检查代次。事务守卫在成功、发送失败、超时、调用者丢弃等路径清理表项。已过期的应答不能唤醒新一代任务。
5. 地址列表按授权进入候选合并。仅包含更近 DHT 节点时推进下一轮查询，不能把路由节点直接当下载 Peer。释放查询许可不关闭共享端口。停止节点由其所有者统一执行。

### 6.2 独立 HTTP 下载

`任务 → 开启受权通道 → 请求范围 → 解析响应头 → 决定是否续传 → 受限读取 → 顺序写入与同步 → 提交断点 → 下一范围或结束`。

- [Client::open](../src/http/connect.rs) 返回 `(ChannelLease, Wire)`。HTTP/1 和 HTTP/2 实现统一的 request、available、read_into。握手、头部长度、拖尾字段和正文定界在原驱动处理。
- 保留 206 范围与强验证器检查，遇到 200 回退和 416 按当前布局及证据重新判断。不能将旧资源的断点直接拼接到新内容。文件路径允许的跳转每跳重新授权。Tracker 控制请求保持禁止跳转。
- [正文拷贝](../src/http/body.rs) 在窗口内读写，按已有同步阈值提交，取消未提交部分不能推进可恢复偏移。响应头解析成功不等于文件完成。保留 H2 流控、驱动轮询和现有的连接关闭方式，跨任务连接池不在本轮引入。

### 6.3 从内核到 Flutter

采用 [原生管理协议](../native/README.md) 的现行 WebSocket 唤醒和游标机制。网络模块禁止直接更新 UI、提交 SQL 或替代任务驱动发布完成。

| 事件 | 处理 |
|---|---|
| 启动或重连 | 先拉 `tasks/changes`。reset 时取 `tasks/list`。不要为展示历史记录启动下载驱动。完成历史按既有规则从存储读取 |
| 新增候选、连接状态或提交进度改变 | 沿用已有变更合并。增量按任务实例号合入 summaries，按 removed 删除，缺少展示字段时批量补取。成功处理整批后推进游标 |
| 首次打开详情 | 调用 `tasks/inspect`。运行态和存储态走同一个入口。后续仅当前实例出现在变化集合时刷新。关闭详情或切换任务后抛弃迟到结果 |
| 仅流量改变 | 允许只有 bt_traffic，列表和详情都无需重新读取 |
| 暂停、切网、删除、重新添加 | 依照任务实例号、运行编号及网络代次隔离，不能靠 hash 或路径判断旧事件是否还有效 |

## 7. 连接准入、生命周期与背压

### 7.1 一个资源只由一个所有者归还

| 资源 | 起点 | 释放时刻 |
|---|---|---|
| Tracker 独占发现许可 | 站点到期且 `discover` 成功 | 单站 run 退出、取消或等待被丢弃。换 IP 仍属同一次通告，每次实际地址尝试重新经过 dial |
| Peer 通道 | 来源、策略、容量、代次校验通过，进入 pending | 握手前撤销进入 draining。握手后转 live，按 7.4 提案在关闭确认前仍计费 |
| DHT 查询 | 节点共享 UDP，另取查询许可和事务号 | 查询结束归还事务和查询许可，端口另由节点拥有 |
| µTP 通道 | 与 TCP 共用 BT 准入，同族端口按需复用 | 释放逻辑连接，不能关闭其他会话仍在使用的端口 |
| 速率令牌 | 实际拨号准入时进入滑动窗口 | 一秒到期，失败、取消也不提前退款 |
| 文件请求、带宽、磁盘窗口 | 任务可运行且取得相应许可 | 消费、拒绝、超时或中止时按已有所有权释放，不能跨本地等待无限预读 |

**口径**　[现行配置](../native/src/config.rs) 为全局连接 200、单任务 20、单 IP 32、并发拨号 200、每秒发起 20。BT 同任务 V1/V2、入站和出站共用预算，Peer 上限 19。首轮有未检查站点时 Tracker 上限 20，全部已有结果后为 1，缩容不强拆在途。私有单站及更小的自定义限额优先。详见 [连接预算](connection-budget.md)。物理套接字、逻辑流、在途尝试和速率令牌必须分别理解。

### 7.2 现行共享配额下的提交预估

以下是旧配额的兼容算法，保留用于对照和回滚。新设计采用 7.3 的分类口径，不再从任务 Peer 余量中扣 Tracker。

当前 `Peers::fill` 主要依据全局 usage 和本地 pending 裁剪。先改善批量提交，保留原子准入。避免提前锁定一批物理名额，防止重复计费及未轮询的 Future 囤积额度。

1. 从 [State::check_task](../src/network/capacity.rs) 抽出只读的任务占用计算。保留连接 ID 去重、draining、复用命中和排除当前 attempt 的原语义。DHT 查询不扣单任务物理连接。对新增普通直连查询，排除项为空。
2. 新增内核私有方法 `Network::bt_submit_room(task, epoch, wanted) -> usize`。同一网络锁内先处理失效记录和代次，再从现有容器计算以下余量。全部使用 `saturating_sub`。结果只用于控制一次提交批次，不发许可、不扣速率。
3. wanted 为零或无候选时直接返回，不更新公平队列。同一轮只调用一次现有 `bt_turn` 选择任务，替换原 `bt_dial_room` 调用，禁止两次出队。保留到期 Tracker 的临时让位和待处理引荐的既有约束。仅在有已到期、未撤权的候选时登记等待。
4. `wanted` 由本地并发上限减 `pending.len()` 得出。已经进入 network 的 pending 被任务占用计算覆盖，各约束取最小值，不能将 pending 再从任务余量中减一次。同一批内部每提交一个候选就减一个本地名额。在 Peers 内维护仅跟随本轮 Future 的首次轮询标记，尚未首次轮询的普通直连存在时不再补下一批。首次轮询或丢弃时撤销标记，复用原有驱动唤醒与定时重查。该标记不记录物理占用，网络层仍是唯一账本。
5. 实际连接继续走 [Planner](../src/network/planner.rs) 的单地址原子校验。预估之后竞争失败可以回到本地等待。IP、代理、授权、复用命中、入站、打洞和回调规则都以最终检查为准。普通直连预估不拦截已有连接复用或特殊授权路径。

```text
P = 任务内已占用的 Peer 连接数，按同一连接 ID 去重
T = 任务内独占发现数
候选批量上界 = min(
  wanted, Peer上限 − P, 任务上限 − P − T,
  全局可用普通连接, 并发拨号余量, 一秒速率余量
)
最终批次 = 在既有引荐和让位约束下，按任务轮转后允许提交的数量
```

假设已有 15 个 Tracker 和 2 个 Peer，待拨 17 个，速率剩 8 次，其余限制充足。只提交 `min(17,17,3,8) = 3` 个。若此时入站抢到 1 个名额，最终最多再准入 2 个。第三个返回本地等待并保留授权，不能新增远端失败。

**防止停顿**　速率耗尽时等最早令牌过期。旧共享配额下容量耗尽时有容量通知和有界重查。应用暂停清理不等容量竞争。收到通知后重算。不能因预估为零永久跳过 `make_room`。任务撤权、暂停、掉线时终止等待。不能持有网络锁跨 await。

**计量**　`peer_attempt` 目前在提交 Future 时抽样。保留其“调度”含义。实测物理拨号只在测试驱动的地址准入点计数，远端完成以握手、已验证交付分别观察。不可用 `attempt` 计算公网连接成功率。无需新增数据库字段。

### 7.3 连接由谁持有，何时应当让位（P3 更新提案）

**决策**　调度器持有任务与下一次执行时刻，执行器借用可用会话或申请新许可，原有 Network 负责最终准入和归还。把长期 TCP 占用、正在执行的请求与有限的 Peer 会话分开看。沿用一套网络账本，按现有连接和许可的用途分类，避免再维护三套计数。

| 用途 | 持有者与结束条件 | 计入的限制 |
|---|---|---|
| HTTP(S) Tracker | 一次通告持有独占请求。读完有界响应、失败或取消就关闭，不在重询间隔保留连接 | 临时请求、物理安全上限和拨号速率。即使底层是 TCP，也不占任务的 Peer 名额 |
| UDP Tracker / DHT | Tracker 同一地址的两个事务用完即释放。DHT 节点保留共享端口，单次查询只归还事务 | 发现并发、事务数和实际套接字。共享端口只计一次 |
| HTTP 文件 | 响应体结束才可归还本次资源。即使下载持续数小时，也按活动请求管理。暂不新增空闲连接池 | HTTP 作业、并行区间、窗口、底层连接与流量，不能在收到响应头时提前释放 |
| TCP Peer | 会话拥有通道。同一有效会话连续请求元数据或分片时复用，入站与出站、双向引用按连接 ID 去重 | 计入持有的 TCP 连接及 Peer 会话。新建时先占 pending，转 live 不重复增加 |
| µTP Peer | 端口可共享，可靠会话独立持有 ACK、重传、缓冲区及窗口。关闭会话只释放该流 | 不计 TCP 持有名额，计入 Peer 会话与底层安全上限。不能当作无状态 UDP 查询 |

**建议的第一轮实验**　保持全局 200 的现有综合安全上限、单 IP 32、拨号 20 次/秒与既有回调预留。它们约束真实资源，独立于“保留的 TCP 连接数”。将单任务 20 用于有状态的 BT Peer 会话，TCP 和 µTP 合计最多 20。Tracker 单独沿用每任务首轮最多 20、维护期 1，受全局剩余额度限制。若必须严格维持每任务所有操作合计 20，使用 7.2 兼容模式。这两种口径不能同时成立。新口径下单任务首轮最多可同时有 20 个 Peer 和 20 个通告，需用多任务回环验证公平性。若全局 200 个位置均不可释放，任何请求仍要排队，不保证发现必有空位。

**改动入口**　将 [任务检查](../src/network/capacity.rs) 中的布尔用途替换为内部枚举，区分 BT Peer、Tracker 和其他用途。Tracker 继续走 [discover](../src/network/discovery.rs) 的站点、全局与速率检查。拆开首轮站点上限和 Peer 上限，取消固定减一。入站、拨号、Peers::fill 和预估读取同一上限。P3 新公式只去掉 7.2 的任务内 T 扣减，仍计入全局已用量。按用途隔离现有让位逻辑，不能在任务内重复为 Tracker 预留一格。保留自定义更低的调用方硬限制，HTTP、ED2K 的既有准入不变。

**资源竞争时同时检查收包时间和请求保护期。** 适用于已就绪的托管 BT Peer，包括入站和出站 TCP、独立 µTP 会话。短请求、共享 UDP 端口及建连尝试沿用各自时限。

```text
首次绑定一个新业务请求     protected_until = request_at + 10s
竞争回收的最早时刻         pressure_at = max(last_rx_or_ready + 10s, protected_until)
常规空闲回收的最早时刻     normal_at = max(idle_at, protected_until)
```

- `last_rx_or_ready` 取该流最近一次实际收包时刻，尚未收包时取连接就绪时刻。`idle_at` 按最近收包或有效传输与宿主空闲时限计算，默认 180 秒。时间点均使用单调时钟。
- 同一个请求只在成功绑定到 Ready 连接时更新一次保护期。持有连接本地锁时读取本次单调时间作为 `request_at`，直接覆盖旧值，不读取旧保护期。即使还在排队写入也受保护。新业务请求包括元数据、块、证明、打洞协调及绑定的反向请求。保活、纯发送、分次写入、同一请求重传和未绑定的候选都不续期。并发请求的保护期可以重叠，不能把 20 条并发请求折算为 200 秒。
- 请求结束不回拨保护期。绑定时刻 + 10 秒只限制主动让位与常规空闲回收。请求自身的写入、应答、进度和总时限继续生效，取消、撤权、换网、协议要求立即中止和真实网络故障不等保护期。与原规则一致，凡因回收关闭，未完成关联请求均返回超时。
- 若连续绑定新请求，每次都可能推迟回收。第一版保持这一语义。需要防止长期占位时，可另行试验在有竞争且已满 10 秒未收包时，暂停向拟让位连接分配新块，待恢复收包或竞争消失后解除。该限派策略不计入本次规则。

| 时序 | 竞争回收最早时刻 |
|---|---|
| 第 0 秒收包，第 8 秒有竞争，此后无新请求 | 第 10 秒 |
| 第 9 秒绑定一个或同时绑定 20 个请求 | 第 19 秒 |
| 上例在第 14 秒又绑定一个新请求 | 第 24 秒 |
| 上例第 16 秒收到一条控制帧 | 第 26 秒。其他请求自身的截止时间不变 |
| 第 9 秒绑定，原请求第 12 秒已超时，期间无收包 | 第 12 秒只结算该请求。若协议允许保持连接，最早第 19 秒回收 |

1. **确认缺口。** 只为已到期、授权有效且确实受连接容量限制的需求让位。任务、IP、入站和全局限制按当时的缺口匹配。限速、DNS、退避和 Tracker 自身并发已满不构成让位理由。
2. **按时复查。** 竞争出现时立即计算候选的 `pressure_at`。已经到期才选择回收，否则按最早时刻唤醒。不用等待方的排队时间重置收包时间。只在可运行连接中选择收包最早的合格连接。应用暂停直接撤销，不等竞争门槛。扣除已在关闭且能解除对应限制的名额，一个缺口只选一条。
3. **关闭并补位。** 核对最新状态和缺口，提交关闭后禁止继续绑定。各请求超时一次，连接级只冷却一次，建议 15 秒并保留已有更长的退避。驱动确认释放后才通知等待者。20 个名额占满时，不能在已有连接仍处于 Closing 时先建第 21 条。

### 7.4 可选的 connect、回收和容量唤醒（P3 提案）

**连接准入。** 调度器调用业务请求。需要保持会话的适配器实现 `connect`，内部复用 [ChannelLease::connect](../src/network/planner.rs) 的已有连接、兼容的在途尝试或新许可。新建获准后开始建连计时。[Transport::connect](../src/network/types.rs) 执行已准入计划。HTTP(S) 单次请求内部管理临时连接，UDP Tracker 的 Connect 报文只获取协议 ID，DHT 查询只申请事务。

**收包、绑定与回收共用一个同步边界。** [读取入口](../src/network/direct/stream.rs) 的普通读取和 try_read 均覆盖。仅本逻辑流实际读到正字节才更新 `last_rx`。有效正文上传可延后常规空闲回收，不能代替收包。业务请求在绑定成功时更新保护期，完整写出后才开始计应答时限。

**巡查。** 每个 Network 只有一个可取消的巡查任务，持有弱引用。常规巡查建议每 5 秒。有竞争时另外按最早的 `pressure_at` 唤醒。收包和新请求只会推后最早回收时间，早先的定时器醒来必须重新计算。需求变化、资源释放或停机立即唤醒。常规与竞争回收均需检查保护期。

```text
复核缺口、连接 ID、网络代次、last_rx 和 protected_until
  → Ready 变为 Closing，冻结原因和时刻，禁止新绑定
  → 各请求所有者取走未完成记录，返回一次超时，释放窗口
  → 关闭底层读写端或独立 µTP 流，确认一次
  → 账本移除，解锁后发送容量变化通知
  → 原等待者按公平顺序重新申请
```

- **同时发生。** 网络锁只用于复核缺口和账本，锁顺序为网络锁再到连接锁。收包、绑定和请求结算只需连接本地同步。先绑定则延后回收，先提交关闭则拒绝绑定并重选连接。登记与更新时间必须原子生效，失败的登记不能续期。锁内不等待 I/O 或执行外部回调。
- **一次结算。** 已交付、已取消或已超时的记录不再参与。以提交关闭的时刻归因，自身截止已到的请求保留原超时原因，其余标明回收超时。迟到应答、定时回调和底层取消不能覆盖已有结果。外部等待按连接 ID、代次和请求序号隔离，协议仍按原有键匹配。无法区分新旧同键应答时隔离旧通道。
- **协议清理。** [会话](../src/bt/session.rs) 与 [元数据读取](../src/bt/magnet/fetch.rs) 在读写及本地等待中都能接收关闭信号。原 [Progress::monitor](../src/bt/session/lifecycle.rs) 保留对本地阻塞、半帧和写入的有界保护，普通空闲关闭统一经过保护期检查。未完成半帧不能提交，已交付的校验或存储工作继续。
- **资源确认。** [State::reap](../src/network/pool.rs) 当前会移除失去有效引用的 live。提案让 Closing 条目在最后一个 I/O 持有者退出之前继续计入 [全局、任务、IP 及入站额度](../src/network/capacity.rs)。暂停清理也要等待底层释放确认，且无需等待保护期。
- **唤醒。** 先订阅容量变化，再尝试准入。关闭确认、拨号失败回滚及临时许可归还后，锁外通过独立 watch 发信号。[排空通知](../src/network/mod.rs) 保持原职责。[受限调用方](../src/runtime/bittorrent/peers.rs) 只跳过纯容量的 250/500 毫秒兜底等待，不跳过授权、限速和远端退避。竞争失败继续等待，撤权或换网及时退出。

### 7.5 运行时上下文字段全表（P3 提案）

以下为评审用的 Rust 字段定义。沿用的类型仍归原模块所有。所有时间点均为 Tokio 单调时钟，只在内存中使用。

| 范围 | 字段调整 |
|---|---|
| 任务、建连 | 复用 Context、Pending 和现有准入账本。任务不持有每个请求的计时器 |
| 引擎 | 固定时间参数集中定义，运行时只保留唤醒与停止信号 |
| 连接 | 合并 PeerLife 和 PeerState。连接生命周期只存一份，由同一把本地锁保护 |
| 请求 | 原 BoundRequest 的 8 个直接字段收为 RequestSlot 的 3 个。连接归属由会话提供，截止时间随阶段保存 |
| 关闭 | 关闭原因和请求超时结果共享同一组回收原因。退出守卫只负责确认资源释放 |

#### 7.5.1 任务、网络与巡查

```rust
// runtime/bittorrent/driver.rs · 原有任务上下文
struct Context {
    h: EngineHandle,                      // 引擎
    id: TaskId,                           // 任务实例
    limits: Limits,                       // 网络上限
    config: Arc<BtConfig>,                // BT 配置
    explicit: Option<ExplicitPeers>,      // 手动指定的 Peer
    status: watch::Sender<Status>,        // 任务状态
}

// network/mod.rs · 所有 Network 克隆共享同一份账本和巡查信号
struct Network {
    inner: Arc<Mutex<State>>,              // 原有准入账本
    changed: Arc<Notify>,                 // 关闭排空
    signals: watch::Sender<()>,           // 控制或网络变化
    pool: Pool,                           // 原有资源池
    reclaim: Arc<ReclaimRuntime>,         // 新增
}

// 新增 · 固定策略值不随每个运行时实例重复保存
const PRESSURE_IDLE: Duration = Duration::from_secs(10);
const REQUEST_GRACE: Duration = Duration::from_secs(10);
const IDLE_SCAN_INTERVAL: Duration = Duration::from_secs(5);
const PEER_COOLDOWN: Duration = Duration::from_secs(15);

// 新增 · 每个引擎一份
struct ReclaimRuntime {
    demand_changed: Notify,               // 唤醒唯一巡查任务，重新计算缺口
    capacity_changed: watch::Sender<()>,  // 真实释放后唤醒容量等待者
    stop: CancellationToken,              // 引擎关闭
}
```

[State](../src/network/mod.rs) 原有 `epoch`、`limits`、`streams`、`pending`、`draining`、`live`、`incoming`、`discoveries`、`dials`、`bt_waiting` 继续负责准入和公平性。[公平队列](../src/network/discovery.rs) 的 1.5 秒提示不能代表长期资源需求。新增 `blocked: HashMap<WaitId, CapacityWait>` 仅保存仍有效的阻塞需求，`WaitId` 使用单调分配的本地编号。等待守卫退出即移除。竞争截止时间从相关连接计算，无需为每条连接创建定时任务。

#### 7.5.2 容量等待与建连

```rust
// 新增 · 只登记当前确实受限的候选，不占连接位
struct CapacityWait {
    task: TaskId,                         // 需求归属
    epoch: u64,                           // 网络代次
    source: Option<Source>,               // 有来源的候选需重验
    purpose: Purpose,                     // 申请用途
    address: Option<SocketAddr>,          // 已知实际地址时检查 IP 限制
    incoming: bool,                       // 入站限制
    valid_until: Option<Instant>,         // 资格或邀请到期
    cancel: CancellationToken,            // 候选失效或调用方退出
}
enum Purpose { BtPeer, Tracker, Other }

// 新增 · 等待方持有，结束时删除对应 blocked 项
struct WaitGuard {
    net: Network,
    id: WaitId,
    changes: watch::Receiver<()>,         // 第一次检查容量前订阅
}

// network/pool.rs · 原有建连记录，键为 AttemptId
struct Pending {
    exclusive: bool,                      // 是否独占
    callback_wait: bool,                  // 等待回调
    source: Source,                       // 含任务实例、协议和 Peer 引用
    direction: Direction,                 // 上传或下载
    connection: ConnectionId,             // 成功后沿用
    path: Path,                           // 实际路径
    address: Option<SocketAddr>,          // 目标地址
    started: Instant,                     // 获准时间
    deadline: Instant,                    // 建连截止
    cancel: CancellationToken,            // 撤销建连
    done: CancellationToken,              // 唤醒合并等待者
}
```

等待方在检查容量和登记需求时共用一次账本锁。复核时仍需确认来源和实际地址有效。竞争范围根据当时的实际限制求交集。候选只受限速、Tracker 并发、拨号中数量或退避限制时，关闭 Ready 连接无助于解除限制。等待方只保留各自到期唤醒，不登记让位需求。

#### 7.5.3 持有连接与关闭确认

```rust
// network/pool.rs · 键为 ConnectionId，任务和 Peer 从 source 取得
struct Connection {
    pause: Option<watch::Sender<bool>>,    // 独立内核的双向暂停状态，应用暂停时退出
    source: Source,                       // 当前授权来源
    address: SocketAddr,                  // 计入 IP 限额
    path: Path,                           // TCP 或 µTP 等
    incoming: bool,                       // 入站标记
    capacity: usize,                      // 逻辑流容量
    cancel: CancellationToken,            // 先写入原因，再唤醒驱动
    peer: Option<Arc<Mutex<PeerLife>>>,   // 新增，仅托管 Peer 持有
}

// 新增 · 连接的唯一共享状态。连接 ID 复用 live 的键
struct PeerLife {
    epoch: u64,                          // 创建时网络代次
    ready_at: Instant,                   // 尚未收包时的起点
    last_rx: Option<Instant>,            // 最后一次正字节读取
    protected_until: Instant,            // 初始为 ready_at，绑定时直接覆盖
    idle_at: Instant,                    // 常规空闲截止，初始为 ready_at + 配置时长
    next_request_id: u64,                // 在同一连接内递增，禁止回绕复用
    phase: ConnectionPhase,
}
enum ConnectionPhase {
    Ready,
    Closing { at: Instant, reason: CloseReason },
}
enum ReclaimCause { Pressure, Idle, Protocol }
enum CloseReason { Reclaimed(ReclaimCause), Cancelled, Completed, TransportError }

// 驱动在实际释放最后一个 I/O 端后消费一次
struct CloseGuard {
    net: Network,
    epoch: u64,
    connection: ConnectionId,
}
```

只保留一份请求保护截止时间。下面的绑定更新与槽位登记在同一个短临界区完成。时间加法在正式实现中用 checked_add，单调时钟在锁内采样。巡查使用最新值复核，不能直接执行旧定时器的关闭建议。

```rust
impl PeerLife {
    fn on_request_bound(&mut self, request_at: Instant) {
        self.protected_until = request_at + REQUEST_GRACE;
    }

    fn pressure_at(&self) -> Instant {
        let rx = self.last_rx.unwrap_or(self.ready_at);
        (rx + PRESSURE_IDLE).max(self.protected_until)
    }

    fn normal_at(&self) -> Instant {
        self.idle_at.max(self.protected_until)
    }
}
```

收包更新 `last_rx` 和 `idle_at`。有实际上传进展时仅更新 `idle_at`。常规时限由原会话配置提供，暂停切换不伪造传输。无需在连接内重复保存最近请求时间、所有请求的保护期或用于回收的最近传输时间。关闭确认按原条目的代次和 ID 配对，移除条目即表示 Closed。

#### 7.5.4 关联请求、截止时间与结果

```rust
// 原协议容器中的一个未完成槽位，完成时取走一次
struct RequestSlot<K> {
    id: u64,                             // 本连接内唯一序号
    key: K,                              // 协议匹配键
    phase: RequestPhase,                 // 当前阶段及有效截止时间
}
enum RequestPhase {
    Bound,                               // 已登记，父时限仍由调用方控制
    Writing { deadline: Instant },        // 裁剪后的写入时限
    InFlight { sent_at: Instant, deadline: Instant }, // 等应答或正在读正文
}

// 沿用上层原有成功值和错误类型，内部携带超时归因
enum TimeoutCause { Write, Reply, Progress, Total, Reclaimed(ReclaimCause) }
```

绑定与发完是两个时刻。前者仅写连接的保护截止，后者用 `min(父截止, sent_at + 应答预算)` 生成在途截止。原有协议解码器已区分正在读头和读正文，这两个阶段不重复保存同一组时钟。单个请求计时不受同一连接的其他请求影响。

| 原有持有者 | 协议匹配键 K | 回收动作 |
|---|---|---|
| [元数据及片层](../src/bt/magnet/fetch.rs) | 扩展握手、元数据索引或哈希 Query | 当前等待返回超时，已交付的结果保留 |
| [分片窗口](../src/bt/pieces.rs) 和 [读写循环](../src/bt/session.rs) | Block，包含片号、偏移和长度 | 包括发送前已认领及接收中的块。每块超时一次，RequestLease 随其当前持有者释放 |
| [哈希证明](../src/bt/session.rs) | asking 中的 Query | 取走本轮等待并超时，未验证数据不提交 |
| [打洞协调](../src/bt/pex/punch.rs) | 转发连接 ID 和目标地址 | 显式通知此连接的等待者超时，不能只丢弃发送端 |
| [反向上传](../src/bt/upload.rs) 和 [证明发送](../src/bt/proof_upload.rs) | 对端 Block 或 Query | 已绑定未完成的应答工作本地超时，结束队列与写入，无需向已关闭连接发错误帧 |

`RequestSlot` 直接替换原协议槽位里重复的键和时间字段。原窗口许可仍归当前持有者，不能复制。会话内的请求共享所属连接和代次。跨会话的打洞等待沿用原连接 ID 与目标地址，附带代次和序号校验。无需每个分片再持有 Arc 或额外登记全局请求表。各持有者按关闭时刻及同一原因结算，连接级回收原因传递至 [Peer 退避分类](../src/runtime/bittorrent/peers.rs)，不能在分类前丢失。未绑定候选、已完成记录和其他流不参与。

## 8. 截止时间和重试归属

### 8.1 第二阶段的时间模型

现状有两个直接冲突。[单地址超时](../src/bt/tracker/scheduler.rs) 为 12 秒，而 [UDP 第一次重传](../src/bt/tracker/udp.rs) 要等 15 秒。[Session::start_due](../src/bt/tracker/session.rs) 只对部分首次通告额外限制整站时长，其余多地址请求可能累加。前次任务 4099 的可见结果中有 10 条成功记录落在 12～13 秒，另有 120 秒和 144 秒的超时。样本是去重后的事件，不足以推导每个地址的成功概率。

拟新增 `src/network/timeout.rs`，用 Tokio 单调时钟传递截止时间，具体参数放在各协议模块。请求截止时间仍由请求所有者判断，不依赖 7.4 的连接巡查。

```rust
// 提议的私有接口，Instant 指 tokio::time::Instant
struct Deadline(Instant);
impl Deadline {
    fn child(self, cap: Duration) -> Self;     // min(parent, now + cap)
    fn remaining(self) -> Duration;            // saturating_duration_since(now)
    fn expired(self) -> bool;
}
enum TimeoutStage { Resolve, Connect, Tls, Handshake, Reply, Progress, Total }
```

Deadline 派生 Copy，配置先校验非零和时长上界。构造及裁剪使用 checked_add 防止溢出。每次新建 socket、发包或重传前检查截止时间。不能只依赖超时包装器阻止一个已就绪的 Future 在到期后发包。撤销优先，其次是总时限，然后才是阶段时限。禁止从子操作延长父操作。

| 时钟 | 起止点 | 基线 | 第二阶段建议试验 |
|---|---|---|---|
| 等待站点、配额或冷却 | 本地排队到准入 | 到期队列与唤醒 | 保留。不算远端无响应 |
| Tracker 整站 | 取得许可后开始执行，含 DNS 和所有 IP | 首次部分场景 12 秒，其余可能累积 | 常规通告试验 30 秒硬上限，收尾仍受更短的外层停止时限控制 |
| DNS | 调用解析到获得结果 | 12 秒 | 5 秒且受整站限制 |
| HTTP(S) Tracker 地址 | TCP、TLS、写入、响应头和受限正文一起计时 | 12 秒 | 第一轮仍取 12 秒，先隔离总预算的影响。细分建连与 TLS 时限须在 control_get 内测量 |
| UDP Tracker 地址 | 同一地址的 Connect 与 Announce | 12 秒 | 试验 20 秒，允许 15 秒时一次重传，但受剩余整站时间裁剪 |
| Peer | 单次路径准入后建连及握手 | TCP 建连最多 5 秒，网络尝试 12 秒，另有父期限与协商回退 | 先保持。握手证据充分后再单测延长路径预算。禁止顺带修改 HTTP、DHT、ED2K |
| 已建立 BT 会话 | 收包空闲和在途分片进度 | 宿主 idle 180 秒，有请求的分片无进展最多 30 秒 | P2 保留分片停滞检查。P3 容量竞争回收需同时达到收包空闲门槛和请求保护截止，所有未完成关联请求超时 |
| DHT、µTP | RPC 发出后等答。传输层等待 ACK | DHT 应答最多 5 秒，µTP 独立 RTO | 保留各自重传、流控和上层终止规则 |

**P2 实施点**

1. 在 Session 构造单次通告时携带专用的 Tracker 时间配置。保留现有公开 Settings 的构造方式，测试用私有构造入口注入时钟配置。库调用方原有更严格的限制保持有效。宿主若要试 20 秒 UDP，必须显式提供独立的 Tracker 地址预算，不能在原 12 秒外面再套 20 秒。
2. `Request::run` 保留对 Discovery 的所有权以及取消优先顺序。整站用一个绝对截止时间包住 `contact`。替换原本按 first 条件施加的外层 12 秒，不能叠加两只相互矛盾的计时器。调用者 `Session::next(deadline)` 被丢弃时保留已有取消语义，不将调用者超时自动记成每站失败。
3. `Attempt.timeout` 改为 `deadline`。地址阶段进入一次，TLS、HTTP 读取、UDP 两个事务均继承剩余时间。保留内层读写空闲保护。收包后校验代次及来源。UDP 无效回包不得重启计时。HTTP 解析前执行原始大小限制。
4. 地址级失败在总预算尚有余量时尝试下一授权地址。若第一个 UDP 地址耗尽 20 秒，整站剩 10 秒，第二地址最多再用 10 秒。DNS 若已耗 3 秒，则第二地址仅剩 7 秒。预算内允许重传，不能保证每个地址都能重传。所有地址结束只向站点结算一次。
5. 失败归因只在实际发起或等待的代码位置产生。内部附加阶段或在该处记录现有诊断。出口仍映射到已有 Failure / BtError。无法区分时保留原始大类。仅记录必要的操作、阶段、站点序号和耗时，禁写 URL、密钥、原始包、Peer 身份和路径。不新增逐包日志、表或逐节点长期指标。

### 8.2 失败与动作矩阵

| 场景 | 当前执行者的动作 | 下一步与统计 |
|---|---|---|
| 额度不够、速率耗尽、本地 Busy | 不开新 socket。已持有的临时许可按作用域释放 | 调度器等待，不能记远端失败，不能跳过来源策略 |
| URL、目标地址或私有来源被拒 | 拦在授权边界，不发包。按既有策略处理剩余合法地址 | 安全拒绝与远端超时分开，不通过其他协议绕行 |
| Tracker 的一个 IP 超时或 I/O 失败 | 关闭当前交换，检查整站余量与下一个地址 | 有余量且有候选才继续，实际新地址重新扣速率。不产生第二次站点统计 |
| 正确事务返回拒绝、Retry::Never 或畸形应答 | 按协议解析并终止本轮 | Session 处理站点退避或本次会话禁用，不换 IP 规避拒绝 |
| UDP 无关或过期事务 | 计量后丢弃，不交付 | 保持原等待期限，不追加业务重试 |
| TCP 网络失败 | 只对现有允许原因进入 µTP 回退。先检查有效期、代次和授权 | 同一逻辑候选只结算一次。协议、身份或校验失败不触发线路回退 |
| 容量让位或常规连接回收 | 关闭时对绑定且未完成的请求逐一返回带原因的超时 | 仅退回未完成工作。连接级只冷却一次，不能按请求数放大失败、触发传输回退或打洞 |
| 无有效分片进展 | 取消剩余块，回收窗口，按协议中止会话 | 交还未提交工作，保留已验证部分，沿用传输退避 |
| 暂停、删除、换网、调用者取消 | 停止新工作，取消在途请求，关闭并归还资源 | 应用暂停时保存安全进度与历史，移除本轮运行实例。旧回执不得覆盖新运行结果 |
| 文件写入、同步或校验失败 | 存储与校验路径各自分类 | 本地磁盘失败不归咎于 Peer。不得提前提交进度 |

## 9. 资源释放与故障时序

```text
等待资格 → 准入 → 通信中 → 协议结果 → 业务接受或拒绝 → 下次调度
             │        │           │
             └────────┴───────────┴─ 撤销 → 停止新 I/O → 排空或关闭 → 唤醒
```

- **Tracker**　当 pause、删除或切网与回复同时就绪时，取消优先。`Session::next` 的 Guard 和发现层 Waiting 处理被丢弃的 Future。检查 in_flight 被清除、未执行的站点仍可调度、旧代次没有新增候选。[Discovery::drop](../src/network/discovery.rs) 归还许可并通知等待者。不能在 Handler 再手工减一次。
- **Peer**　由 [驱动](../src/runtime/bittorrent/driver.rs) 持续轮询持有窗口和半帧的工作。撤销时不要仅清空候选表。暂停时终止解析和正文会话，保留已验证提交。恢复时按新运行编号、网络代次和当前策略重新核验公开任务的历史地址，不重放旧授权。私有任务仅使用当前受信 Tracker 的候选。
- **共享端口**　一个 UDP 查询或 µTP 流结束不应关闭其他会话。换网或关闭引擎时端口所有者先停止接收新事务，再取消旧代次并等相应工作退出。清理时比较注册身份，防止旧驱动误删新端口。
- **完成和停止**　保留选片下载完成与整份种子完成的区别。按站点记录 started/completed，维持原有 completed、stopped、分享和关闭期限。应用暂停成功要求存储提交与本轮资源清理均已确认。删除按既有事务语义执行。

## 10. 开发顺序、交付物和回滚

每一行单独提交、单独验收。只合并已通过该行验证的改动。建议先交付 P1a、P1b，后续以单独的行为实验评估。

| 阶段 | 文件与操作 | 通过条件 | 回滚边界 |
|---|---|---|---|
| P1a · 已在副本验证 | `src/bt/tracker/{mod,scheduler,exchange}.rs`，引入 Endpoint 和借用的 Attempt。将 HTTP 调用、映射及 UDP 分发移入 exchange | 单站 Request 无分协议收发分支。拒绝协议、TLS、UDP、私有来源、重试和取消测试通过 | 还原这 3 个文件，原 Session、wire、udp 及公共类型完整保留 |
| P1b · 已在副本验证 | `src/runtime/bittorrent/{driver,peers,peers/connector}.rs`，抽出 prepare、run、attempt 和连接失败分类 | driver 不再选传输。TCP 优先、邀请、回退、代次和一次结算保持不变 | 还原这 3 个文件，不依赖 P1a |
| P2a · 待开发 | `src/network/{mod,timeout}.rs` 加 Deadline，`src/bt/tracker/{mod,session,scheduler,exchange}.rs` 传递预算。先用原时限验证机制，再单独启用整站上限 | 假时钟覆盖同刻取消、子期限裁剪、多 IP 和跨轮释放，不改变其他协议的尝试参数 | 关闭宿主选择的策略，恢复旧时钟路径 |
| P2b · 待实验 | 只在 [原生宿主](../native/src/sources.rs) 启用 Tracker 时间参数，保留 [UDP](../src/bt/tracker/udp.rs) 自己的事务和重传算法 | 丢掉首次 UDP 回复后可重传，且无响应站点无法超过站点总预算继续换地址。停止通告仍能及时结束 | 撤销宿主策略选择，无数据迁移 |
| P3a · 待开发 | 按 7.3 和 7.4 落实可选 connect、分类计费与提交预估 | 复用不重复扣费，入站、邀请和速率窗口不退化 | 回退至 7.2 的原有共享限额 |
| P3b · 待开发 | 补充关闭确认、容量变化信号和等待分支 | 关闭中仍计费，真实释放后能及时补位 | 保留原有定时重查作为兜底 |
| P3c · 待开发 | 按 7.4 和 7.5 统一巡查与请求超时，迁移旧 monitor 的职责 | 竞争时满足 10 秒无收包和最新请求保护到期两个条件，全部关联请求各结算一次 | 同步撤销巡查并恢复原有空闲监控 |
| P4 · 可选 | 独立测试配置只调整 BT 单任务总量和对应 Peer 上限。不在本轮改产品值 | 多任务下没有饥饿、内存和首片耗时可接受且收益可重复 | 回滚至本轮试验前的配额。无数据库或 FFI 变更 |

**配置落点**　`native` 与内核是两个 crate。P2 在 Tracker Client 内部增加可选策略，现有 `Client::new` 与 `with_trusted_roots` 保持默认。为宿主增加向后兼容的 Rust builder，例如 `Client::with_timeouts(self, TrackerTimeouts) -> Result<Self>`，不给公开 Settings 的 struct literal 增加必填字段。保持旧调用方与自定义限制的既有语义。拒绝零值和不安全的溢出。开关仅存在于宿主构造处，无需向 Flutter 暴露。P1 不需要这个 API。

**P4 的前置条件**　7.3 启用后若测试 40 个 Peer，应按 40 个会话算，Tracker 另计。下述 40/39 仅用于旧共享口径对照。　基线的 `BT_TASK_CONNECTIONS` 同时影响首轮 Tracker 硬上限和 `BT_PEERS`，`Limits.per_task` 又与 HTTP、ED2K 共享。只改一个常量不能实现“任务 40、Tracker 20、Peer 39”。实验应先把 BT 总量、首轮 Tracker 上限和维护期预留解耦。网络硬检查与调度预估读取同一份有效限额。在 BT 准入中选择任务特定上限，保持其他协议原值与调用方更严格的限制。评估 `task_streams`、来源、窗口和入站配额是否会先触顶。全局仍为 200，先做单变量对照。

### 10.1 验证过的第一阶段

在基线的独立源码副本应用上述 6 个文件，未修改其他模块。新增 `unsupported_scheme_cannot_fall_through_to_http`，验证未知协议拒绝且 UDP 走专用分支。构建与测试使用 macOS、Rust 1.101.0，允许测试进程绑定本机回环地址。

```sh
# 从引擎根目录运行。传入评审补丁的实际路径。
git apply --check --whitespace=error-all /path/to/communication-p1.patch

# 在已应用补丁的隔离副本运行
cargo test --locked --offline -p download-kernel --lib --test bt --test network --test http --test mixed
cargo test --locked --offline -p download-kernel --tests
```

第一条测试命令覆盖 541 项通过。完整版包含前述测试，共 **888 项通过，0 失败，8 项按套件默认忽略**。忽略项依赖外部 libtorrent 参考客户端和 C++ 工具链。此结果仅覆盖 P1 的内核代码，没有执行公网测速、Flutter 打包或 P2～P4 行为验证。

## 11. 逐项验收清单

| 编号 | 位置与场景 | 必须断言 |
|---|---|---|
| A1 | [Tracker 报文](../tests/bt/tracker/wire.rs) 测试 HTTP 分块体、IPv6、错误证书、重定向、错误事务和 Connection ID 到期 | 只有合法响应进入会话，HTTP 不降级，UDP 旧事务不匹配，拒绝的等待要求保留 |
| A2 | [Tracker 会话](../tests/bt/tracker.rs) 测试双版本、暂停途中取消、单站私有切换、首轮滑动窗口 | 共享上限不超额，恢复不过度通告，旧 Tracker ID 与授权不泄漏，两个启动站都能收尾 |
| A3 | [Peer 生命周期](../tests/bt/runtime/peer_lifecycle.rs) 测试半帧暂停、换网、单连接让位、远端关闭 | 未完成块不提交，已有验证保留，暂停后驱动、连接和窗口归还，恢复使用新连接且不读取旧帧 |
| A4 | [DHT](../tests/bt/dht.rs) 及 [DHT 单元测试](../src/bt/dht/tests.rs) | 错源、错 ID 和旧代次无效，丢弃请求后不滞留事务，其他请求可继续用端口 |
| A5 | [HTTP](../tests/http.rs)、[混合协议](../tests/mixed.rs) 与 [网络](../tests/network.rs) | 现有续传、帧边界、共享资源限制和释放测试全部通过 |
| B1 · 新增 | P2 在 `network/timeout.rs` 用暂停时钟测试父截止 30 秒、DNS 3 秒、IP A 20 秒、IP B 7 秒 | 到 30 秒归还本次许可。第三地址无发包。退避只结算一次 |
| B2 · 新增 | P2 真实 UDP 回环加可控时钟，丢首包，在第 15 秒后响应 | 有效重传能完成。错事务、错动作、无关包不延长时限。剩余预算不足时不越界重传 |
| B3 · 新增 | P2 模拟同一轮询中切网和有效响应同时就绪，另测停止预算早于地址期限 | 取消优先、无新候选、无本地处罚、无迟到发包、收尾没有复用普通 30 秒预算 |
| C1 · 旧口径回归 | P3 用 15 个在途 Tracker、2 个 Peer 和 17 个到期候选，启动前再插入一个入站 | 第一次只提交 3 个，最终新增不超过 2 个。无 CPU 空转、无重复扣费 |
| C2 · 新增 | P3 两任务错峰启动，首任务长握手，第二任务等待速率。再覆盖超过 10 个任务 | 额度释放后等待者获得机会。单纯限速不触发回收。取消后等待记录过期，速率令牌不退款 |
| C3 · 新增 | 连接 0 秒就绪，8 秒开始竞争，9 秒绑定新请求。另测无新请求且竞争在第 12 秒才出现 | 有请求时第 10 秒和第 18.999 秒都不关，第 19 秒仍未收包才回收。无新请求的对照组在第 12 秒立即回收 |
| C4 · 新增 | 9.999 秒成功读入控制帧、写成功、纯上传、零字节或同一端口其他流收包 | 仅本流正字节令竞争截止移到 19.999 秒。原应答截止不变。单纯发送不阻止让位 |
| C5 · 新增 | 20 条中一条 Closing，两个候选争用，释放恰在检查和挂起之间 | 确认前无第 21 条。确认后无需推进兜底时钟即可补一条。重复通知不超限，不清除速率或远端退避 |
| C6 · 新增 | 同一连接混合绑定未发、部分写入、多个在途块、接收半帧。另测元数据、证明、打洞及反向任务 | 所有关联项各收一次超时，尚未绑定者继续等待。窗口只释放一次，半帧不提交，保留已完整交付工作 |
| C7 · 新增 | 请求自身到期、回收、取消、完成按不同顺序提交。再注入迟到包和旧代次关闭回执 | 原因只取一次，超时不重复，已完成和已取消的结果不变。不误删新会话，连接级退避最多一次 |
| C8 · 新增 | 候选撤回、授权过期、等待跨越原 1.5 秒提示、本地限速、任务与 IP 同时满、多个关闭中条目 | 仅真实持续的容量缺口触发回收，选中者能解除相应限制。已在关闭的名额不重复驱逐 |
| C9 · 新增 | 无竞争，第 179 秒绑定请求，常规时限在第 180 秒到。另测普通请求单独超时 | 保护至第 189 秒，之后才允许常规回收。仅请求超时且连接保留时，其余关联请求继续 |
| C10 · 新增 | 第 9 秒同时登记 20 个请求，随后原请求发生分段写和重传 | 保护截止仍为第 19 秒。第 14 秒新绑定一个请求才更新到第 24 秒，无每请求累加 |
| C11 · 新增 | 竞争定时器即将唤醒时绑定请求、收到数据或先提交关闭，分别交换顺序 | 绑定先成功则推迟至新的保护截止，收包先发生则重算收包期限。关闭先提交时拒绝绑定，保护期不变 |
| C12 · 新增 | 请求自身截止早于保护期，另测换网、撤权和取消 | 请求按原时限结束且只结算一次。保护期不延长请求时限，不阻止强制撤销 |
| D1 · 旧口径对照 | P4 相同调度序列和模拟地址，基线 20/19 对比 40/39，至少包含快速成功、慢响应、全失败和两个任务争用 | 按相同窗口比较首次有效分片、实际拨号、有效交付、峰值资源和等待时间。基线未完成也须报告。不可用调度计数代替拨号 |

**验收方法**　A 组是现有测试入口和回归责任，不能把“套件通过”视为每个故障组合都有独立断言。B、C、D 是后续新增场景。单元用 Tokio 暂停时钟，回环用受控服务端和通道同步，等待确定的发包或释放事件后再推进时间。每例结束检查 Pending、Discovery、等待队列、活动通道和请求窗口回归基线，允许设计内的共享端口存续。保留原生管理层的概要更新和当前任务详情刷新测试。

### 11.1 参考设计与复用范围

- [Nacos RpcClient](https://github.com/alibaba/nacos/blob/develop/common/src/main/java/com/alibaba/nacos/common/remote/client/RpcClient.java) 提供业务请求入口和当前连接分离的参考。本项目用 Session 和 Endpoint 落地。
- [RocketMQ 响应处理](https://github.com/apache/rocketmq/blob/develop/remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingAbstract.java) 说明如何按关联标识完成等待者。只在已有并发事务的 DHT 等路径使用，沿用协议自身标识。
- [Netty ChannelPipeline](https://netty.io/4.1/api/io/netty/channel/ChannelPipeline.html) 提供入站解码、出站编码与业务处理的边界。Rust 使用静态枚举和函数组合。
- [libtorrent 站点分发](https://github.com/arvidn/libtorrent/blob/v2.1.3/src/tracker_manager.cpp)、[BEP 15](https://www.bittorrent.org/beps/bep_0015.html)、[BEP 5](https://www.bittorrent.org/beps/bep_0005.html) 用于核对 Tracker、UDP 事务和 DHT 语义。项目特有的配额和超时仍需独立验证。

配套说明见 [BT 协议与事件字典](bt-protocol.md)、[Peer 架构](bt-peer-architecture.md)、[任务恢复](task-loading.md)和[生命周期验收](task-lifecycle-implementation.md)。

