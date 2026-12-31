# BT Peer 连接架构决策

原生应用通过 TCP 连接和接收 Peer，涵盖磁链解析、下载和上传。TCP 失败后按调度策略退避。UDP Tracker 和 DHT 仍用于发现节点。

## 连接与发现

[任务调度器](../src/runtime/bittorrent/peers.rs)合并 Tracker、DHT、PEX 和显式地址。相同任务、寻址版本和地址的重复候选保留原有退避。同一优先级的到期候选在 IPv4 和 IPv6 之间轮换。UDP Tracker 和 DHT 独立使用数据报。

[出站连接](../src/bt/connect.rs)只拨 TCP。失败后按本次结果设置下次调度时间。入站连接由 [TCP 监听器](../src/runtime/inbound.rs)按握手分派。明文和 MSE 协商共用同一套准入限制。

## 任务调度

元数据和文件阶段共用每任务 30 个 Peer 名额，入站与出站合计。PEX 只交换候选，不发起协调连接。连接上的元数据、正文和上传共享同一个 TCP 字节流。详细参数见[任务级资源配额](connection-budget.md)。
