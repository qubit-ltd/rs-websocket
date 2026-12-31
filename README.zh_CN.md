# Qubit WebSocket

[![Rust CI](https://github.com/qubit-ltd/rs-websocket/actions/workflows/ci.yml/badge.svg)](https://github.com/qubit-ltd/rs-websocket/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://qubit-ltd.github.io/rs-websocket/coverage-badge.json)](https://qubit-ltd.github.io/rs-websocket/coverage/)
[![Crates.io](https://img.shields.io/crates/v/qubit-websocket.svg?color=blue)](https://crates.io/crates/qubit-websocket)
[![Rust](https://img.shields.io/badge/rust-1.100.1+-blue.svg?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![English Document](https://img.shields.io/badge/Document-English-blue.svg)](README.md)

`qubit-websocket` 为 Rust 服务提供带资源上限的 Tokio WebSocket 客户端。后台 worker 可以订阅已有的事件端点、读取处理进度，并在服务退出时结束会话。库负责连接、协议收发、已接纳消息的有界队列和 WebSocket 写缓冲上限。等待中的 `send()` future 仍各自持有消息内容，因此这些上限并非整个会话或进程的总内存上限。事件格式、业务确认及断线后的处理策略仍由应用决定。

## 安装

在 Rust 1.100.1 或更新版本的项目中加入：

```toml
[dependencies]
qubit-websocket = "^0.5"
tokio = { version = "1.53", features = ["macros", "net", "rt-multi-thread", "sync", "time"] }
```

部分合法 WebSocket 握手响应需要 `tungstenite` 修复；仅依赖本 crate 不会自动获得该修复。需要这些响应的应用必须在 Cargo 根清单中添加 patch，详见[消费者握手依赖兼容性](doc/user_guide.zh_CN.md#消费者握手依赖兼容性)。

`connect()` 和 `connect_with()` 需要同时启用 I/O 与时间驱动的 Tokio runtime。手动构建时，`tokio::runtime::Builder::new_current_thread().enable_all().build()?` 会启用二者。缺少所需驱动时调用任一连接方法可能 panic。正在执行的 `session.close()` 也需要调用方 runtime 的时间驱动；若未启用则可能 panic。

下面的入门流程要求 WS 或 WSS 服务端已经启动，并能识别示例中的订阅内容；本库不会启动服务端。

可选的 `config` feature 读取 `qubit_config::Config`。应用直接依赖与 `qubit-websocket` 解析到的 `qubit-config` 依赖必须具有相同的 Cargo package identity 和来源。使用同级 checkout 时采用以下布局：

```text
workspace/
├── app/
├── rs-websocket/
└── rs-config/
```

从 `app/Cargo.toml` 使用以下配置：

```toml
[dependencies]
qubit-websocket = { path = "../rs-websocket", version = "^0.5", features = ["config"] }
qubit-config = { path = "../rs-config", version = "^0.17", default-features = false }

[patch.crates-io]
tungstenite = { path = "../rs-websocket/vendor/tungstenite" }
```

`config` feature 使用 `qubit-config` 0.17 提供的公共 `Config` 和 `ConfigError` 类型。从 0.2 迁移时，请更新直接依赖及这些类型的导入；`WsClientBuilder::from_config` 的调用形式和配置键保持不变。


根清单中的 patch 用于选择 vendored 握手修复。使用已发布的 websocket package 时，应用和 websocket 依赖也必须从相同的已发布来源解析到相同的 `qubit-config` package identity。详见[中文配置指南](doc/user_guide.zh_CN.md#从配置读取客户端设置)、[English configuration guide](doc/user_guide.md#load-client-settings-from-config)和[消费者握手依赖兼容性](doc/user_guide.zh_CN.md#消费者握手依赖兼容性)。

数值选项校验失败时，可通过 `WsError::config_failure()` 查看不包含配置值的 `WsConfigFailure`。适用范围及返回 `None` 的情况见[用户指南中的错误说明](doc/user_guide.zh_CN.md#错误与排障)。

## 快速开始

这个 worker 展示连接、发送订阅、持续接收直到对端关闭、出现错误或应用发出停机信号，再检查终态快照并执行有时限的关闭握手。`send` 返回成功只代表消息进入出站队列，不代表已经送达服务端或完成业务处理。

<!-- doc-example: id=readme_consume group=readme modes=default,config -->
```rust,no_run
use qubit_websocket::{WsClient, WsMessage};

async fn consume_events(
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let client = WsClient::builder().build()?;
    let mut session = client.connect("wss://events.example.com/ws").await?;
    session
        .send(WsMessage::Text("subscribe:job-42".to_owned()))
        .await?;

    loop {
        let next = tokio::select! {
            _ = &mut shutdown => break,
            next = session.receive() => next,
        };
        match next {
            Some(Ok(WsMessage::Text(event))) => println!("任务事件：{event}"),
            Some(Ok(WsMessage::Binary(bytes))) => println!("二进制事件：{} 字节", bytes.len()),
            Some(Err(error)) => { eprintln!("会话终止：{:?}", error.kind()); break; }
            None => break,
        }
    }

    let close_result = session.close().await;
    println!("会话终态：{:?}", session.termination());
    close_result?;
    Ok(())
}
```

宿主服务持有外部一次性通道的发送端。它停止生产者并等待任务结束后，再发送停机信号；下面的 `serve` 接收该通道的接收端，宿主也可以据此等待 worker 任务结果。

<!-- doc-example: id=readme_worker group=readme modes=default,config -->
```rust,no_run
use std::{error::Error, future::Future};
use tokio::sync::oneshot;

async fn run_worker<F, Fut, S>(
    start: F,
    stop_producers_and_wait: S,
) -> Result<(), Box<dyn Error + Send + Sync>>
where
    F: FnOnce(oneshot::Receiver<()>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static,
    S: Future<Output = ()>,
{
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let mut worker = tokio::spawn(start(shutdown_rx));

    tokio::select! {
        result = &mut worker => {
            result??;
            return Ok(());
        }
        _ = stop_producers_and_wait => {}
    }
    let _ = shutdown_tx.send(());
    worker.await??;
    Ok(())
}
```

helper 通过 `tokio::select!` 同时等待 worker 和宿主停机信号。worker 先结束时立即返回其结果；宿主先发出停机信号时，helper 通知 worker 并等待关闭结果。宿主提前释放发送端也会触发停机。端点地址和订阅格式由服务定义；`send` 只表示消息进入队列，不是业务确认。`close()` 握手受会话配置的超时限制。worker 在事件循环退出后先执行关闭，再打印终态；若 `close()` 返回已有终态错误或 `Timeout`，worker 结果会将停机失败交回服务处理。关闭超时只限制 WebSocket 关闭过程，不是 worker 的总停机期限；业务处理和任务等待仍需应用制定停机策略，详见[停机与恢复](doc/user_guide.zh_CN.md#停机取消与恢复)。

将 worker 函数传给 helper 即可启动任务。传入的停机 future 应在服务停止生产者并等待其结束后完成：

<!-- doc-example: id=readme_serve group=readme modes=default,config -->
```rust,no_run
async fn serve(
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_worker(consume_events, async move {
        let _ = shutdown.await;
    })
    .await
}
```

宿主保存与该接收端对应的发送端；生产者停止并完成收尾后，宿主发送 `()`。如果发送端提前释放，接收端也会结束并启动相同的停机流程。

端点地址、订阅格式和事件含义由你的服务定义。要运行命令行示例，可查看 [`examples/ws_client.rs`](examples/ws_client.rs) 与 [`examples/wss_client.rs`](examples/wss_client.rs)；运行前同样要准备好服务端。

`termination()` 返回 `Closed { code }` 表示 WebSocket 关闭协议已完成，`code` 保留对端提供的状态码，具体含义由应用按服务协议判断。例如 `1009` 表示对端以消息过大为由关闭连接，不代表订阅成功；`Error { kind }` 则表示关闭或其他终止过程发生故障。快速开始中的打印只用于诊断展示，不代表数据已持久化或业务已确认。

释放 `WsSession` 会请求本地有界关闭，即使仍有克隆的 `WsSender`，它们也不能继续接纳消息；已入队但尚未写出的消息可能被丢弃。Drop 不会等待或报告对端关闭结果；需要检查结果时请显式调用并等待 `session.close().await`。HTTP 升级期间的普通网络 I/O 故障归为 `WsErrorKind::Transport`。完整且有效的 HTTP/1.1 401 响应归为 `Handshake`，详情为 `Some(401)` 和 `Some(WsHandshakeFailure::Status(401))`；结构化升级校验和 HTTP 响应格式错误也可归为无状态详情的 `Handshake`。HTTP 版本错误（包括 HTTP/1.0 401）归为 `Protocol`，状态和握手原因均未记录。详见[错误指南](doc/user_guide.zh_CN.md#错误与排障)。

`send()` 在消息无法入队时返回 `WsSendError`。如果应用需要保留被拒绝的消息，可使用 `try_send_recoverable()` 和 `send_recoverable()` 获取 `WsSendFailure`；[使用指南](doc/user_guide.zh_CN.md#取回出站队列拒绝的消息) 展示了遇到背压后等待一次的处理方式。`MessageTooLarge` 与 `Closed` 应按服务策略处理。队列接纳错误与会话终态 `WsError` 是不同边界；成功入队也不代表消息已送达或得到确认。

读端观察到对端 Close 或以错误结束后，驱动会先关闭出站接纳，再等待写端执行有界关闭动作。此时新发送和等待容量的发送都会收到 `Closed`；先前已接纳但尚未写出的消息可能被丢弃。已接收入站队列的消息仍会先于终态结果交给应用。

## 能力与边界

- 通过 HTTP/1.1 按 RFC 6455 连接 `ws://` 和 `wss://`。
- IPv6 URL 字面量要用方括号括起，例如 `ws://[::1]:8080/events`；TCP 目标解析会校验括号内的地址。带作用域标识的 IPv6 地址不受支持，WSS 仍会校验证书链和服务端身份。
- TLS 可使用标准 WebPKI 根证书、在其上追加证书，或只信任显式指定的证书。
- 普通 `ws://` 连接不初始化 TLS。`wss://` 优先使用应用已安装的 rustls provider；若尚未安装，则仅为当前连接使用 aws-lc，不修改进程默认 provider。需要 ring 或自定义 provider 时，请在应用启动阶段显式安装；已安装的 provider 不兼容时返回 `WsErrorKind::InvalidConfig`。
- 支持默认及单次连接请求头，并可提议 WebSocket 子协议。一个 `HeaderMap` 可以为同名头保存多个值；单次连接请求头会按名称整组替换默认值，同名默认值不会与连接级值混合，其他默认头仍保留。协议保留头由库管理，调用方不能覆盖。
- 对入站帧、重组后的消息，以及双向队列分别设置消息数量和 payload 字节上限。
- [出站 payload 队列预算](doc/user_guide.zh_CN.md#设置资源预算并处理背压)与 WebSocket 写缓冲上限是两项独立限制；写缓冲会额外增加 14 字节以容纳最大数据帧头，并增加 131 字节以容纳最大客户端控制帧。最小有效 payload 预算下仍可处理 Ping/Pong/Close；这不代表会话总内存上限，也不保证帧一定送达。
- 应用接收文本或二进制消息；会话驱动负责处理 Ping、Pong、Close 和终态错误。入站队列已满且容量恢复前又收到业务消息时，会话以 `WsErrorKind::InboundBackpressure` 结束；若没有额外消息，则 `no_progress_timeout` 到期后以 `WsErrorKind::Timeout` 结束。两条路径都会尝试发送 `1013` Close，但写入失败时无法保证对端收到。这些都是会话故障，不是业务确认；`WsSendError::Backpressure` 则表示出站消息未能入队。
- `try_send` 在容量不足时立即给出结果；`send` 等待可用容量。两者都不表示对端已收到或业务已经处理。

客户端不提供 WebSocket 服务端、浏览器支持、代理、自动重连、消息重放、压缩，也不支持 HTTP/2 或 HTTP/3 WebSocket。业务确认、重试决策和断线后的恢复由应用负责，包括避免重复业务操作。

不要把所有 `Closed` 都视为业务成功：`1000`、`1009` 或未提供状态码分别意味着什么，应由应用协议决定，必要时还要核对服务端状态。`close()` 返回 `Ok(())` 只说明协议收尾完成，不证明订阅成功或数据已可靠处理。

## 延伸阅读

- [English user guide](doc/user_guide.md) · [中文用户指南](doc/user_guide.zh_CN.md)
- [Architecture](doc/architecture.md) · [架构说明](doc/architecture.zh_CN.md)
- [Rust API 文档](https://docs.rs/qubit-websocket)
- [English README](README.md)
- [产品需求](doc/prd.zh_CN.md)

## 测试

```bash
# 使用默认 feature 集运行测试
cargo test --locked

# 使用项目声明的全部 feature 运行测试
cargo test --all-features --locked

# 运行项目 CI 检查
./.infra/bin/ci-check.sh

# 检查代码覆盖率
./.infra/bin/coverage.sh

# 编译两种语言文档中所有已标记的 Rust 示例
python3 -m unittest discover -s scripts/tests -p 'test_check_doc_examples.py'
python3 scripts/check-doc-examples.py --mode default
python3 scripts/check-doc-examples.py --mode config

# 将当前源码作为独立 patched 消费者进行探测（输出路径须为绝对路径）
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-patched --mode patched

# 重现历史 registry 0.30.0 限制
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-baseline --mode baseline
```

覆盖率检查使用与共享 CI 工作流一致的 `cargo-llvm-cov` 0.9.4。
文档检查需要 Python 3.11 或更新版本和 Cargo。示例使用当前检出的
`qubit-websocket`。config 示例使用当前 `Cargo.toml` 声明的相同
`qubit-config` 版本和来源；相对路径从该清单所在目录解析。每个生成的
示例 workspace 都继承 crate patch，并以当前检出的锁文件作为解析起点。

## 许可证

Copyright (c) 2025 - 2026. Haixing Hu.

本项目基于 Apache License 2.0 授权。完整许可证文本请参阅
[LICENSE](LICENSE)。

## 贡献

欢迎贡献。请遵循 Rust API 指南，及时更新公共 API 文档与测试，并在提交
Pull Request 前运行 `./.infra/bin/align-ci.sh` 格式化代码，运行
`./.infra/bin/ci-check.sh` 对齐 CI 要求。

## 作者

**Haixing Hu** - *Qubit Co. Ltd.*

仓库地址：[https://github.com/qubit-ltd/rs-websocket](https://github.com/qubit-ltd/rs-websocket)
