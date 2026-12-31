# 架构说明

本文说明 `qubit-websocket` ^0.5 的现行结构。也可阅读 [English version](architecture.md)。早期设计记录保留供历史参考；当前行为以本文、源码和 API 文档为准。

开发依赖 `qubit-web` 按 `^0.3` 要求从 registry 解析。本 workspace 将 crates.io 的 `tungstenite` patch 到本地 `vendor/tungstenite`；依赖已发布 `qubit-websocket` crate 的应用不会继承这些 workspace 设置。受影响的消费者须在自己的根清单配置固定 Qubit Git fork patch。当前消费者验证覆盖 patched 源码与打包路径，baseline 模式会重现历史 registry 限制；这些探针不能推断任意服务端的兼容性。

## 分层与职责

客户端与握手层校验端点和请求选项，建立传输连接并完成 HTTP/1.1 WebSocket 升级。握手成功后创建 `WsSession`；若失败，会在会话创建前返回 `WsError`。TLS 信任策略和请求头由应用通过 client builder 配置。普通 `ws://` 连接不初始化 TLS。构建后的 `WsClient` 使用 `Arc` 持有已校验且不可变的选项；克隆客户端会共享这份选项和延迟构建的 TLS 配置缓存。每个独立构建的客户端都有自己的选项分配和 TLS 缓存，因此其信任策略与 TLS 会话恢复状态保持隔离。本地 TLS 恢复集成测试在固定的 TLS 1.3 测试服务端上验证完整握手和恢复握手，也覆盖客户端克隆与独立构建客户端；这个受控测试不保证任意生产服务端都会接受恢复会话。客户端使用应用已安装的 rustls provider；若未安装，则使用该客户端自己的 aws-lc fallback，且不修改进程默认 provider。之后安装的 provider 会在后续 WSS 连接中生效。

IPv6 URL 字面量必须带方括号，例如 `ws://[::1]:8080/events`。握手解析器只在生成 TCP 目标时去掉方括号，并校验其中的 IPv6 地址；带作用域标识的 IPv6 地址不受支持。WSS 仍会校验证书链和服务端身份。

连接计时分阶段进行：`connect_timeout` 包括 DNS 和 TCP；WSS 的 `handshake_timeout` 同时包括 TLS 配置等待与构建、TLS 协商和 HTTP Upgrade。配置构建在阻塞工作线程运行，不会阻塞异步执行器。已提交的工作可能在超时或取消后完成，但只持有客户端缓存，不持有 TCP socket。运行时调度意味着配置超时之和不是严格的墙钟上限。普通 WS 跳过 TLS 初始化。

会话 API 为应用提供接收接口和发送端。入站、出站队列都受消息数量和 payload 字节数限制。`send()` 会等待出站两项预算同时可用，等待期间不预留任一预算；已接纳消息在驱动写出期间仍持有两项预算。`try_send()` 根据已接纳消息立即报告容量情况。成功接纳的消息按 FIFO 排列，但并发等待者不保证严格 FIFO，也不保证不会饥饿，因此较小的消息可以先于较早等待的大消息入队。旧版发送方法在队列无法接纳消息时返回 `WsSendError`，并释放调用时传入的消息。`try_send_recoverable()` 会立即返回 `WsSendFailure`；若开放队列判定消息超限，或在入队前关闭，`send_recoverable()` 也会返回该类型。失败对象保留原消息。取消仍在等待的 `send_recoverable()` 会释放消息，因为取消无法生成返回值。关闭状态优先：观察到队列关闭后发送会返回 `Closed`，即使消息超限也一样；只有队列仍开放时，超限消息才返回 `MessageTooLarge`。消息成功入队不代表已经送达或得到业务确认；等待中的 future 自身持有 payload，不计入队列预算。

出站 payload 队列预算按逻辑字节数计费，不是 `String` 容量，也不是共享 `Bytes` 底层分配的大小。已入队的短字符串仍可能保留多余容量；即使没有等待中的 send，短字节切片也可能让较大分配继续存活。应用可对自己持有的文本尽力调用 `shrink_to_fit()`，或通过 `Bytes::copy_from_slice(slice.as_ref())` 复制二进制切片、解除对大分配的共享持有，但复制需要成本；克隆可能仍共享分配。出站 payload 队列预算与 WebSocket 驱动的写缓冲上限是两项独立限制。写缓冲额外增加 14 字节以容纳最大数据帧头，并增加 131 字节以容纳最大客户端控制帧，因此最小有效 payload 预算下仍能处理 Ping/Pong/Close。这两项预算都不是整个会话精确的内存上限；如果传输 I/O 无法继续，预留空间也不能保证对端收到帧。

`WsSession` 持有接收权和会话存活权。释放它会同步请求驱动执行有界本地关闭，并关闭两侧队列；仍被克隆持有的 `WsSender` 会因发送队列关闭而返回 `WsSendError::Closed`，不能延长会话寿命。已入队但尚未写出的消息可能被丢弃。Drop 不等待关闭握手，因此不能据此观察对端是否确认；要取得关闭结果，应用必须显式调用 `close().await`。

单个驱动任务持有协议 I/O，以及读写两个 future。它处理 Ping、Pong 和 Close 控制帧，将文本与二进制消息交给应用。读端观察到对端 Close 或返回错误时，驱动会先关闭出站接纳，再等待写端执行有界关闭动作；等待容量的发送者会被唤醒并收到 `WsSendError::Closed`。已接纳但尚未写出的消息可能被丢弃，已接收入站队列的消息仍会先于终态结果交付。正常发布终态前，读写 future 均已完成或已被释放。驱动只记录一个终态，应用可通过 `termination()` 查询。

私有 `session::internal::driver` 模块负责协调读写结果；`driver/reader.rs`、`driver/writer.rs` 和 `driver/close.rs` 分别负责读取数据流、队列与 Ping 调度、关闭动作。`SessionFailure` 将稳定的 `WsErrorKind` 与可选的安全 `std::io::ErrorKind` 放在一起，`TerminalState` 在同一终态锁下发布这两项信息。只有直接的运行期 `TungsteniteError::Io` 会提供诊断类别；原始错误文本不会保留。`WsSession::termination()` 仍只投影现有公共 `WsTermination`，`receive()` 和 `close()` 可通过 `WsError::io_error_kind()` 提供选中的 I/O 类别。协议故障和 deadline 到期没有 I/O 类别，公共终态变体保持不变。

入站队列满时，驱动最多暂存一条等待入队的消息，同时继续轮询控制帧。容量恢复前若又收到业务消息，会话以 `WsErrorKind::InboundBackpressure` 结束；若没有额外业务消息，则 `no_progress_timeout` 到期后以 `WsErrorKind::Timeout` 结束。两条路径都会尝试发送 `1013` Close，但写入失败时无法保证对端收到。这些都是会话故障，不代表业务处理完成或对端确认关闭。

## 结果边界

| 结果 | 含义 | 应用职责 |
| --- | --- | --- |
| `WsSendError` | 出站消息未能进入会话队列。 | 决定等待、延后、拒绝请求或停止生产。 |
| `WsTermination::Closed { code }` | WebSocket 关闭握手已完成；若对端提供状态码，则原样保留。 | 按应用协议解释状态码。`1009` 不代表业务成功。 |
| `WsTermination::Error { kind }` | 关闭协调或其他终止操作失败，会话以错误结束。 | 诊断并选择恢复策略；库不会自动重连或重放消息。 |
| `WsErrorKind::InboundBackpressure` | 已有一条消息等待入队时，又收到额外入站业务消息。 | 排查消费滞后，并由应用决定重连、重放或补偿。 |
| `receive()` 或 `close()` 返回的 `WsError` | 会话级操作报告故障；终态接收错误只交付一次。 | 处理错误，并确认停机结果。 |

`WsErrorKind::Transport` 覆盖连接建立、运行期传输 I/O，以及 HTTP 升级期间的普通网络 I/O。完整且有效的 HTTP/1.1 非 101 响应（例如 401）映射为 `WsErrorKind::Handshake`、`Some(401)` 和 `Some(WsHandshakeFailure::Status(401))`；结构化 WebSocket 升级校验和 HTTP 响应格式错误也可映射为无状态码的 `Handshake`。HTTP 版本错误映射为 `Protocol`，状态和握手原因均未记录（包括 HTTP/1.0 401）。因此，只有完整解析出有效 HTTP/1.1 响应的对端 HTTP 拒绝才归为 `Handshake`。数值选项校验会给 `InvalidConfig` 附加不含配置值的 `WsConfigFailure`；手动构造的错误及 TLS provider 配置错误可能没有该原因。TLS 错误仍单独归类。驱动任务故障归为 `WsErrorKind::Internal`。发送队列接纳失败属于 `WsSendError`，不会仅因一次发送失败就变成会话终态错误。

## 依赖与消费者边界

握手协议栈使用 registry `tokio-tungstenite` 0.30.x，本 workspace 将 `tungstenite` patch 到本地 `vendor/tungstenite`。独立消费者夹具则 patch 到 Qubit Git fork 提交 `b24a4442be0247a71fe9ee4e520eb483ac1b2873`；下游 Cargo 根不会继承本 workspace 的 vendor patch。需要修正响应处理的应用应采用[消费者握手指南](user_guide.zh_CN.md#消费者握手依赖兼容性)中的根清单配置和维护步骤。patched 源码与解包包路径的探针通过，baseline 会重现 registry 0.30.0 限制。

## 停机流程

优雅停机时，服务先停止生产者，再通知 worker 并等待它结束。worker 停止消费后调用 `close().await`，并检查终态。关闭握手受配置的超时限制；若对端未及时完成，停机操作会返回超时或已记录的终态错误。期限到达时，`WsSession::close()` 会请求中止驱动并在期限内返回，但不保证外层驱动任务在返回瞬间已经完成 join。需要确认关闭结果时，应显式等待关闭流程，不能用丢弃会话代替。

事件解码、持久化、业务确认和断线恢复均由应用负责。尤其是，协议关闭完成不能证明队列中的命令已被处理，也不能证明已消费事件已持久化。

## 延伸阅读

- [中文用户指南](user_guide.zh_CN.md) · [English user guide](user_guide.md)
- [中文 README](../README.zh_CN.md) · [English README](../README.md)
- [Rust API 文档](https://docs.rs/qubit-websocket)
- [更早的设计说明](design.zh_CN.md)
