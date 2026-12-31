# 用户指南

本文面向 Rust 服务开发者，介绍如何使用 `qubit-websocket` ^0.5 消费已有 WebSocket 服务推送的事件。贯穿场景是后台 worker 订阅任务进度，在业务处理中消费事件，并随服务停机结束连接。库负责传输、协议 I/O、有界队列和会话终态；认证策略、事件解码、持久化、业务确认以及断线恢复由应用负责。

可以先按[中文 README 的快速开始](../README.zh_CN.md#快速开始)跑通最短路径，再阅读本指南中的集成选择。服务端需要预先运行；仓库里的 [`ws_client`](../examples/ws_client.rs) 和 [`wss_client`](../examples/wss_client.rs) 是客户端示例，不会启动服务端。

## 消费者握手依赖兼容性

握手协议栈使用的 registry `tungstenite` 0.30.0 会拒绝部分合法的 `Connection` 响应形式（逗号分隔的 token，以及首字段不含 `Upgrade` 的重复字段）。需要接受这些形式的应用必须在自身根清单添加 patch；依赖不会继承其上游的 Cargo patch。在应用 workspace 根清单中与其他依赖并列添加：

```toml
[dependencies]
qubit-websocket = "^0.5"

[patch.crates-io]
tungstenite = { git = "https://github.com/qubit-ltd/tungstenite-rs", rev = "b24a4442be0247a71fe9ee4e520eb483ac1b2873" }
```

更新并检查锁文件，然后运行应用的握手测试：

```bash
cargo update -p tungstenite
cargo tree -i tungstenite
cargo test --locked
```

若依赖树含多个 `tungstenite` 版本，请使用 Cargo 输出中的精确包规格进行更新或检查，不要无差别更新整个依赖图。确认相关 `tokio-tungstenite` 依赖边解析到 patched fork，并检查生成的 `Cargo.lock`。此根 patch 也可能影响应用中共享 `tungstenite` 的其他依赖，因此要验证完整依赖图和对应测试。

若对端响应被拒绝，crate 会在创建会话前返回结构化握手错误。应检查响应头及解析到的依赖来源，不要将其误判为会话或队列故障。真实独立消费者探针中，`patched` 成功表示 fork 路径通过；`baseline` 成功表示历史 registry 限制已重现；`current` 检查当前 registry 行为，限制仍存在时可能失败。`--websocket` 与 `--output` 都要求绝对路径：

```bash
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-patched --mode patched
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-baseline --mode baseline
```

对于解包的 crate，将其绝对目录传给 `--websocket`；包探针可显式提供原始测试源码：

```bash
python3 scripts/check-consumer-registry.py --websocket /absolute/path/to/unpacked/qubit-websocket --test-source /absolute/path/to/handshake_tests.rs --output /tmp/qubit-websocket-package-patched --mode patched
```

已验证源码路径和解包包路径的 `patched` 探针通过，且 `baseline` 重现 registry 限制。这些结果仅描述探针证据，不代表任意应用服务端的行为。

## 为 worker 准备依赖

除了客户端 crate，构造请求头和 TLS 根证书时还需要将相应类型作为直接依赖。项目要求 Rust 1.100.1 或更新版本：

```toml
[dependencies]
qubit-websocket = "^0.5"
tokio = { version = "1.53", features = ["macros", "rt-multi-thread", "sync", "time"] }
http = "1.5"
rustls = "0.23"
```

`connect()` 和 `connect_with()` 都要求 Tokio runtime 同时启用 I/O 与时间驱动。上面的依赖 feature 提供相关 Tokio API；runtime 本身也必须启用这些驱动。手动构建可使用 `tokio::runtime::Builder::new_current_thread().enable_all().build()?`，或同时调用 `enable_io()` 和 `enable_time()`。缺少任一驱动时调用连接方法可能 panic。poll 正在执行的 `session.close()` 需要调用方启用时间驱动，未启用时可能 panic。

下面的代码放在负责上游订阅的 worker 模块中。端点必须接受 `subscribe:job-42`；实际服务应替换为它定义的订阅格式。连接成功表示 HTTP 升级状态码为 101，并可查询协商出的子协议；握手失败则在创建会话前以 `WsError` 返回。

<!-- doc-example: id=guide_subscribe group=guide_subscription modes=default,config -->
```rust,no_run
use http::header::AUTHORIZATION;
use http::HeaderMap;
use qubit_websocket::{WsClient, WsMessage};

async fn subscribe(
    token: &str,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, format!("Bearer {token}").parse()?);
    let client = WsClient::builder()
        .headers(headers)
        .subprotocols(vec!["job-events.v1".to_owned()])
        .build()?;
    let mut session = client.connect("wss://events.example.com/ws").await?;
    println!("升级状态码：{}", session.response_status_code());
    println!("服务端选用的子协议：{:?}", session.selected_subprotocol());
    session
        .send(WsMessage::Text("subscribe:job-42".to_owned()))
        .await?;
    // 下方 receive_events 同时等待事件与停机信号。
    receive_events(&mut session, shutdown).await?;
    Ok(())
}

#[derive(Debug)]
struct AppError(&'static str);

impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for AppError {}

async fn handle_job_event(event: &str) -> Result<(), AppError> {
    // 在这里解码并持久化事件，再发送应用层确认（如服务协议要求）。
    // 只有这些业务步骤全部成功后才返回 Ok(())。
    let _ = event;
    Ok(())
}

async fn receive_events(
    session: &mut qubit_websocket::WsSession,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut processing_failure = None;
    loop {
        let next = tokio::select! {
            _ = &mut shutdown => break,
            next = session.receive() => next,
        };
        match next {
            Some(Ok(WsMessage::Text(text))) => {
                // Shutdown is checked again after this handler finishes.
                // If shutdown wins the next select, queued events may remain unprocessed.
                // The application must bound its I/O and decide how unfinished work is recovered.
                if let Err(error) = handle_job_event(&text).await {
                    eprintln!("应用无法处理该事件：{error}");
                    processing_failure = Some(error);
                    break;
                }
            }
            Some(Ok(WsMessage::Binary(bytes))) => println!("二进制事件：{} 字节", bytes.len()),
            Some(Err(error)) => {
                eprintln!("事件流以 {:?} 终止；请按服务现有恢复策略处理", error.kind());
                break;
            }
            None => break,
        }
    }
    let close_result = session.close().await;
    match session.termination() {
        Some(qubit_websocket::WsTermination::Closed { code: Some(1000) }) => {
            println!("协议正常关闭；请根据服务定义的业务事件或可核对的持久状态确认订阅完成");
        }
        Some(qubit_websocket::WsTermination::Closed { code: Some(1009) }) => {
            eprintln!("对端以消息过大为由拒绝；记录原因并停止本次订阅，调整请求或负载后再决定是否重试");
        }
        Some(qubit_websocket::WsTermination::Closed { code: None }) => {
            eprintln!("对端未提供关闭码；将结果标为未知，核对服务状态后再判断订阅是否完成");
        }
        Some(qubit_websocket::WsTermination::Closed { code }) => {
            eprintln!("关闭协议已完成，应用自定义状态码：{code:?}");
        }
        Some(qubit_websocket::WsTermination::Error { kind }) => eprintln!("终态错误：{kind:?}"),
        None => eprintln!("会话还没有终态"),
    }
    // close 成功只说明协议收尾完成，不代表业务已完成。
    match (processing_failure, close_result) {
        (None, Ok(())) => Ok(()),
        (Some(processing), Ok(())) => Err(Box::new(processing)),
        (None, Err(close)) => Err(Box::new(close)),
        (Some(processing), Err(close)) => {
            eprintln!("关闭也失败了：{:?}", close.kind());
            Err(Box::new(processing))
        }
    }
}
```

令牌应当按机密信息处理，不要写入日志，也不要拼进 URL。`connect_with(url, headers)` 可为单次连接提供请求头；同名请求头会覆盖 `WsClientBuilder::headers` 设置的默认值。一个 `HeaderMap` 可以为同名头保存多个值；后一个来源会用自己的整组值替换前一个来源的同名值。凭据无效时，完整且有效的 HTTP/1.1 401 响应会返回 `Handshake`，且 `status_code() == Some(401)`、`handshake_failure() == Some(WsHandshakeFailure::Status(401))`。HTTP/1.0 401 因版本检查失败而归为 `Protocol`，且未记录这两项详情；升级期间普通网络 I/O 归为 `Transport`。`None` 表示对应详情未被记录。子协议按给定顺序提议。客户端只要提议了一个或多个子协议，服务端就必须选中其中一个，否则握手会失败且不会创建会话。连接成功后，若客户端没有提议子协议，`selected_subprotocol()` 返回 `None`。

如果上面的 `send()` 无法把消息放入队列，worker 调用方会收到原始 `WsSendError`。应用应按服务策略处理 `Backpressure`、`MessageTooLarge` 或 `Closed`。这些队列错误与会话终态 `WsError` 分属不同边界；发送成功也只说明队列已接纳消息。

读端观察到对端 Close 或因错误结束时，驱动会在写端完成有界关闭动作之前关闭出站接纳。之后的新发送和等待容量的发送都会返回 `Closed`。在此边界之前已接纳但尚未开始写出的消息仍可能被丢弃，因此成功入队不保证送达。已接收入站队列的消息仍可在唯一终态结果之前读取。

`handle_job_event(&str) -> Result<(), AppError>` 是应用自行实现的处理边界。上面的占位 handler 会立即返回；接入真实服务时，应在这里解析、持久化，并按需发送业务确认。外部 I/O 和事务都要设置有限期限，重试也要有明确上限。只有必需处理成功后才返回成功并确认事件。本例在处理函数返回 `AppError` 时停止消费并关闭 WebSocket。如果业务处理和关闭都失败，本例返回原始应用错误，并输出关闭错误类别以供诊断；这类输出不保证持久保存。生产环境也可按业务选择有限重试、隔离事件或停止服务。停机不会自动回滚应用事务。

## 从配置读取客户端设置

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

根清单中的 patch 用于选择 vendored 握手修复。使用已发布的 `qubit-websocket` 时，应用和 websocket 依赖也必须从相同的已发布来源解析到相同的 `qubit-config` package identity。详见[英文配置指南](user_guide.md#load-client-settings-from-config)和[消费者握手依赖兼容性](user_guide.zh_CN.md#消费者握手依赖兼容性)。`Config` 和 `ConfigError` 类型来自 `qubit-config` 0.17；从 0.2 迁移时，请更新直接依赖和这些类型的导入，`from_config` 调用形式及支持的配置键保持不变。

配置前缀由应用决定。`websocket` 只是示例，也可以使用 `service.websocket`；空前缀表示选择根配置。选中的配置范围至少要包含一个属性。

<!-- doc-example: id=guide_config group=guide_config modes=config -->
```rust,no_run
use http::HeaderMap;
use qubit_config::Config;
use qubit_websocket::{config_keys, WsClientBuilder};

fn build_client(runtime_headers: HeaderMap) -> Result<qubit_websocket::WsClient, Box<dyn std::error::Error>> {
    let mut config = Config::new();
    config.set(format!("websocket.{}", config_keys::CONNECT_TIMEOUT_MS), 3000_u64)?;
    config.set(format!("websocket.{}", config_keys::SUBPROTOCOLS), vec!["jobs.v1"])?;
    let client = WsClientBuilder::from_config(&config, "websocket")?
        .headers(runtime_headers)
        .build()?;
    Ok(client)
}
```

稳定的相对键名集中定义在 `qubit_websocket::config_keys`：

| 常量 | 相对键名 | 值类型 |
| --- | --- | --- |
| `CONNECT_TIMEOUT_MS` | `connect_timeout_ms` | `u64`，毫秒 |
| `HANDSHAKE_TIMEOUT_MS` | `handshake_timeout_ms` | `u64`，毫秒 |
| `SUBPROTOCOLS` | `subprotocols` | `Vec<String>` |
| `MAX_INBOUND_FRAME_BYTES` | `limits.max_inbound_frame_bytes` | `usize`，字节 |
| `MAX_INBOUND_MESSAGE_BYTES` | `limits.max_inbound_message_bytes` | `usize`，字节 |
| `INBOUND_MESSAGES` | `limits.inbound_messages` | `usize`，条数 |
| `INBOUND_BYTES` | `limits.inbound_bytes` | `usize`，字节 |
| `OUTBOUND_MESSAGES` | `limits.outbound_messages` | `usize`，条数 |
| `OUTBOUND_BYTES` | `limits.outbound_bytes` | `usize`，字节 |
| `NO_PROGRESS_TIMEOUT_MS` | `limits.no_progress_timeout_ms` | `u64`，毫秒 |
| `CLOSE_TIMEOUT_MS` | `limits.close_timeout_ms` | `u64`，毫秒 |

省略的键保留 builder 默认值。路径无效、所选配置范围不存在或为空、出现未知属性、值转换失败时会返回带配置路径上下文的 `ConfigError`。显式零值或相互冲突的 limits 会保留到 `build()`，由数值选项校验返回 `WsErrorKind::InvalidConfig` 和 `WsConfigFailure`。`failure.field()` 返回相对于所选前缀的静态配置键，不包含实际配置值。适配器不执行网络 I/O，也不读取请求头、TLS 信任根或 URL：请求头和信任根通过 builder 方法设置，每次连接的 URL 仍传给 `connect`。

## 选择 WSS 信任策略

默认的 `WsTrustRoots::Default` 使用标准 WebPKI 根证书，适用于常见的公有 CA 服务。若端点由私有 CA 签发，应用应先加载并校验其证书，再将对应的 `rustls::RootCertStore` 交给 Builder：

| 策略 | Builder 调用 | 信任范围 |
| --- | --- | --- |
| Default | 不调用证书方法 | 标准 WebPKI 根证书。 |
| Additional | `.root_certificates(roots)` | 标准根证书加上应用提供的根。 |
| Exclusive | `.exclusive_root_certificates(roots)` | 仅信任应用提供的根。 |

下面是上一节客户端初始化的 Builder 片段。`roots` 必须包含端点证书链对应的 CA；证书如何分发和载入属于应用配置。`Additional` 允许标准根或自定义根验证对端；`Exclusive` 遇到不在所给根证书链上的服务时返回 `WsErrorKind::Tls`，不会降级为明文连接。

<!-- doc-example: id=guide_private_ca group=guide_private_ca modes=default,config -->
```rust,no_run
use qubit_websocket::WsClient;
use rustls::RootCertStore;

fn client_with_private_ca(roots: RootCertStore) -> Result<WsClient, qubit_websocket::WsError> {
    WsClient::builder()
        .exclusive_root_certificates(roots)
        .build()
}
```

如果私有 CA 与公有 CA 服务都应继续连接，改用 `.root_certificates(roots)`。两种模式会影响证书轮换期间可接受的证书链，部署时要明确选定策略。

## 选择 rustls 加密 provider

普通 `ws://` 连接不初始化 TLS。每个构建好的客户端会在首次 `wss://` 连接时延迟创建并复用 TLS 配置和会话恢复状态；该客户端的克隆共享此状态，分别构建的客户端则隔离各自的信任策略和 TLS 状态。服务端支持时，这可以允许后续 TLS 握手恢复会话。客户端优先使用应用已安装的 rustls provider；若尚未安装，则使用 aws-lc fallback，且不修改进程默认 provider。若 fallback 配置创建后才安装 provider，下一次 WSS 连接会针对已安装的 provider 替换配置。若已安装的 provider 不支持安全协议版本，连接会返回 `WsErrorKind::InvalidConfig`；证书链和主机名校验仍会执行。

需要 ring 或自定义 provider 的应用，应在启动阶段、首次 WSS 连接前显式安装所选 provider。WebSocket 客户端不再借连接过程隐式设置进程级 provider；请通过 rustls 的 `CryptoProvider::install_default()` 显式安装，并处理安装结果。

TLS 会话恢复只影响后续 TLS 握手；它不会重连已断开的 WebSocket 会话、重放消息或保证消息送达。

## 消费事件

worker 示例中的 `receive_events` 会在发送订阅后处理事件流。收到的 `WsMessage` 是交给应用解码器的事件；写入存储、更新任务状态和决定是否确认，都属于业务逻辑。示例调用应用自行实现的 `handle_job_event`；应将函数体替换为服务实际的解码与持久化逻辑，并且只有必要业务处理和业务确认全部完成后才能返回 `Ok(())`。`receive()` 返回消息仅说明它已从有界入站队列取出。如果 `select!` 选中停机分支，仍排在 `receive()` 队列中的消息可能尚未处理；只有服务的生产者和完成策略允许时才应停止 worker。

关闭握手完成后，`receive()` 返回 `None`，`termination()` 为 `Closed { code }`，其中状态码保留对端原值，业务含义由应用判断。`Some(1000)` 只表示协议正常关闭，不表示订阅已完成；应通过服务定义的业务完成事件或可核对的持久状态确认业务完成。`Some(1009)` 应记录大小拒绝、停止本次订阅，并调整请求或负载后再决定是否重试；`None` 表示结果尚不能判定，应先核对服务状态。事件处理失败时，本例停止消费、执行关闭，再把 `AppError` 交给调用方；应用也可选择有限重试或隔离，但必须保证业务处理成功后才确认。会话错误通过一次 `Some(Err(error))` 交付，之后 `receive()` 返回 `None`，快照记录 `Error { kind }`。`close()` 发起有时限且可重复调用的关闭握手；对端以 `1009` 关闭但握手已完成时，`close()` 仍可返回 `Ok(())`，这只证明协议收尾成功，不代表订阅成功。关闭回包失败会返回错误；已有终态错误或超时也会从 `close()` 返回，worker 应处理结果。

服务负责创建通道，并持有发送端和任务句柄。将接收端交给 `subscribe`。`run_worker` 同时观察 worker 和服务停机 future：worker 先结束时立即返回其结果；服务停机先到时，helper 发送一次停机信号并等待 worker 结束，以取得 `close()` 结果。worker 成功只说明该 worker 的处理与协议收尾结果，不足以单独证明订阅已完成：

<!-- doc-example: id=guide_worker group=guide_subscription modes=default,config -->
```rust,no_run
use tokio::sync::oneshot;
use std::{error::Error, future::Future};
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
        // 此 future 在生产者停止且服务开始停机后完成。
        _ = stop_producers_and_wait => {}
    }
    let _ = shutdown_tx.send(());
    worker.await??;
    Ok(())
}
```

如果发送端未发送就被释放，接收端也会结束，worker 会走相同的关闭路径。宿主应先停止生产者并等待其结束，再发送停机信号。停机分支与 `session.receive()` 可能同时就绪；若 `select!` 选中停机分支，循环会退出，不会继续取出队列里剩余的消息。本地主动停机随后调用 `close()`；对端以 `1000` 响应只确认协议正常关闭。请通过服务定义的业务完成事件或可核对的持久状态确认订阅完成，并计入停机时尚未处理的消息。终态错误会先交付一次，并记录为 `WsTermination::Error`。若对端未能及时完成有界握手，worker 返回 `WsErrorKind::Timeout`；如果会话已有终态错误，也可能由 `close()` 返回该错误。队列接纳消息不等于对端收到或业务确认。

可以将订阅函数连接到 worker helper，并把 token 移入闭包。宿主服务持有对应的一次性通道发送端，在停止生产者并等待其结束后发送停机信号。如果 worker 先结束，helper 会直接返回其结果，无需等待该信号：

<!-- doc-example: id=guide_run_subscription group=guide_subscription modes=default,config -->
```rust,no_run
async fn run_subscription(
    token: String,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_worker(
        move |shutdown| async move { subscribe(&token, shutdown).await },
        async move {
            // 宿主停止生产者并等待其结束后发送此信号。
            let _ = shutdown.await;
        },
    )
    .await
}
```

## 多个任务共享发送端

一个 worker 可以让多个生产者通过同一会话发送命令。连接成功后调用 `session.sender()`，再克隆 `WsSender` 分给各任务；所有副本共用同一组出站消息数和字节数预算。以下代码放在 worker 的生产者启动处，需要 Tokio runtime。发送成功只是入队；重要命令仍需通过事件流里的业务确认来关联结果。

<!-- doc-example: id=guide_spawn_producers group=guide_spawn_producers modes=default,config -->
```rust,no_run
use qubit_websocket::{WsMessage, WsSession};

async fn spawn_producers(
    session: &WsSession,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let sender = session.sender();
    let first = sender.clone();
    let one = tokio::spawn(async move {
        first.send(WsMessage::Text("pause:job-42".to_owned())).await
    });
    let two = tokio::spawn(async move {
        sender.send(WsMessage::Text("status:job-42".to_owned())).await
    });
    let (one, two) = tokio::join!(one, two);
    one??;
    two??;
    Ok(())
}
```

这个 helper 会等两个生产者任务都结束，并把任务失败（`JoinError`）或入队失败（`WsSendError`）交给调用方。`WsSendError` 表示消息没有进入队列；调用方需要决定是否重试、延后处理或执行过载策略。

旧版 `try_send` 和 `send` 只返回 `WsSendError`；失败时，传入的消息会随调用一起释放。如果应用需要保留未入队的命令，可改用 `try_send_recoverable` 或 `send_recoverable`。它们通过 `WsSendFailure` 同时给出失败原因和原消息，不会克隆消息。

## 取回出站队列拒绝的消息

对于不能因暂时背压而丢弃的命令，可以先尝试立即入队；若队列已满，再把原消息交给一次容量等待。将下面的 helper 放在 worker 的生产者逻辑旁边。其他失败如何处理仍由调用方决定。

<!-- doc-example: id=guide_recoverable_send group=guide_recoverable_send modes=default,config -->
```rust,no_run
use qubit_websocket::{WsMessage, WsSendError, WsSendFailure, WsSender};

async fn enqueue_command(
    sender: &WsSender,
    message: WsMessage,
) -> Result<(), WsSendFailure> {
    match sender.try_send_recoverable(message) {
        Ok(()) => Ok(()),
        Err(failure) => match failure.kind() {
            WsSendError::Backpressure => {
                sender.send_recoverable(failure.into_message()).await
            }
            WsSendError::Closed | WsSendError::MessageTooLarge => Err(failure),
        },
    }
}
```

`enqueue_command` 遇到 `Backpressure` 后最多等待一次。调用方应及时消费返回的失败对象：`Closed` 交给服务的停机或会话恢复流程；`MessageTooLarge` 则按应用规则拒绝命令或重新编码。不要不断积攒失败对象，也不要自动重连并重放。等待中的 `send_recoverable` future 若被取消，消息会随之释放，调用方拿不到失败对象。无论哪种方法返回 `Ok(())`，都只表示消息已进入队列，不代表网络送达或业务确认。

生产者不能等待时可用 `try_send`：`Backpressure` 表示已接纳的消息使消息数或字节容量不足；`MessageTooLarge` 表示单条消息超过出站字节上限；`Closed` 表示会话不再接受消息。会话关闭优先，因此关闭后发送超限消息也返回 `Closed`；只有会话仍开放时，超限消息才返回 `MessageTooLarge`。`send` 会等待消息数和字节两项预算同时可用，等待期间不预留任一预算，因此较小的消息可能先于较早等待的大消息入队；并发等待者不保证严格 FIFO，也不保证不会饥饿。已接纳的消息在队列中和驱动写出期间都继续占用容量。等待中的 future 仍持有自己的 payload，所以队列预算不是总内存上限。取消旧版 `send()` 的等待会丢弃该次尝试，且不占用队列容量；取消 `send_recoverable()` 也会释放消息，无法把它返还给调用方。无论哪种方法都不承诺数据已通过网络送达。遇到 `Backpressure` 时按消息语义处理：可替换的状态更新可以延后或合并；必须送达的命令应等待 `send()` 或向调用方报告过载。不要静默丢弃不可重复的命令，也不要循环调用 `try_send()`。

## 设置资源预算并处理背压

`WsSessionLimits::default()` 的限制为：单个入站帧 1 MiB、重组后的入站消息 4 MiB、每个方向队列最多 64 条消息和 4 MiB payload、无进展等待 30 秒、关闭握手等待 5 秒。应根据事件大小和 worker 可用内存设定预算。帧上限不能大于消息上限，消息上限不能大于 `inbound_bytes`；任意值为零或组合不合法时，`build()` 返回 `WsErrorKind::InvalidConfig`。

连接、握手、无进展和关闭期限都必须大于零，并且能由运行时时钟表示。`Duration::MAX` 不能用于禁用期限；请设置运行时支持的有限时长。

连接计时分为两个阶段：`connect_timeout` 包括 DNS 解析和 TCP 建连；`handshake_timeout` 限制 HTTP Upgrade，对于 WSS 还包括 TLS 配置等待与构建及 TLS 协商。配置构建在阻塞工作线程运行，不会阻塞异步执行器。已提交的工作可能在超时或取消后完成，但只持有客户端缓存，不持有 TCP socket。运行时调度意味着配置超时之和不是严格的墙钟上限。此调整无需迁移源码，但冷 WSS 连接现在可能因配置时间计入期限而更早返回超时。普通 `ws://` 不初始化 TLS。

下面代码放在 worker 创建客户端的位置，缩小了队列容量，目的是展示配置关系；实际数值应根据服务测量结果调整。出站队列满时，`try_send` 会返回 `Backpressure`；`send` 则等待空间释放或会话关闭。

<!-- doc-example: id=guide_bounded_client group=guide_bounded_client modes=default,config -->
```rust,no_run
use std::time::Duration;
use qubit_websocket::{WsClient, WsSessionLimits};

fn bounded_client() -> Result<WsClient, qubit_websocket::WsError> {
    let limits = WsSessionLimits {
        max_inbound_frame_bytes: 256 * 1024,
        max_inbound_message_bytes: 1024 * 1024,
        inbound_messages: 16,
        inbound_bytes: 1024 * 1024,
        outbound_messages: 16,
        outbound_bytes: 256 * 1024,
        no_progress_timeout: Duration::from_secs(30),
        close_timeout: Duration::from_secs(5),
    };
    WsClient::builder().limits(limits).build()
}
```

`no_progress_timeout` 限制等待入站队列容量、应用消息写入及相关 flush 的时间。它不限制正常的空闲读取或尚未完成的帧；库也不会主动探测对端是否存活。若应用需要等待响应的期限，可以包裹接收操作，并按业务协议解释超时：

<!-- doc-example: id=guide_deadline group=guide_deadline modes=default,config -->
```rust,no_run
async fn receive_with_application_deadline(
    session: &mut qubit_websocket::WsSession,
) -> Result<Option<Result<qubit_websocket::WsMessage, qubit_websocket::WsError>>, tokio::time::error::Elapsed> {
    tokio::time::timeout(std::time::Duration::from_secs(60), session.receive()).await
}
```

外层 `Err` 表示应用自己的等待期限已到，不是库返回的 `WsError`，也不能证明网络已断开。取消 `receive()` 不会关闭会话；应用要关闭会话时应显式调用并等待 `session.close()`。这个期限不会增加心跳、自动重连或可靠交付。

应用通过 `receive` 取走消息后才释放对应入站容量。队列已满时，驱动最多暂存一条等待入队的业务消息，同时继续处理控制帧。容量恢复后，这条消息即可入队；若恢复前又收到业务消息，会话以 `WsErrorKind::InboundBackpressure` 结束；若没有额外业务消息，则 `no_progress_timeout` 到期后以 `WsErrorKind::Timeout` 结束。两条路径都会尝试发送 WebSocket `1013` Close，但写入失败时无法保证对端收到。这些都是会话故障，不代表业务处理已完成或对端已收到。排查 `InboundBackpressure` 时，先检查应用取消息的速度是否跟得上输入；排查此处的 `Timeout` 时，检查等待期限以及容量是否曾恢复。出站消息在排队或写出期间占用预算。`WsSendError::Backpressure` 表示已接纳的消息使本次发送容量不足；等待中的 `send` 不预留条数或字节，因此较小的消息可能先入队，并发等待者不保证严格 FIFO，也不保证不会饥饿。不要循环调用 `try_send`，它不会等待容量变化。

## 停机、取消与恢复

优雅停机时先停止生产者并等待其结束，再通知 worker 退出接收循环，最后等待 worker 关闭会话。各阶段的期限由不同参与方负责：

| 阶段 | 期限边界 |
| --- | --- |
| DNS/TCP 建连与 TLS/HTTP 升级 | 使用库的连接和握手配置。示例正在等待建连时，停机信号不会自动取消这次等待。 |
| 等待入队 | `send()` 会等待队列容量，不受 `close_timeout` 限制；何时停止或限制生产者由应用决定。 |
| `handle_job_event().await` | I/O、事务和重试期限由应用设置。当前 handler 返回后，循环才会再次检查停机信号。 |
| WebSocket 协议关闭 | `close_timeout` 只限制关闭操作，不是 worker 的总停机期限。超时会请求中止驱动并返回 `WsErrorKind::Timeout`，但不能保证外层驱动任务此刻已完成 join。 |
| 宿主等待 worker | 单独执行 `worker.await` 没有总期限，宿主需制定自己的停机策略。 |

仅创建 `close()` future 不会开始关闭；必须 poll 该异步方法。若本次调用在等待关闭 gate 时被取消，它尚未发布本地关闭请求。一旦本地关闭请求已发布，取消调用方的等待不会撤销关闭或重新开放出站接纳；驱动会继续关闭流程，尚未写出的排队消息可能被丢弃。只要应用仍保留该 session，就可以再次调用 `close()` 等待结果。若结果尚未缓存，重试会在取得 gate 后计算新的调用方等待期限；这不会重启驱动已经建立的协议关闭期限，驱动可能在重试前已终止或超时。外层 timeout 取消 `close()` 的等待，与 `close()` 自身返回 `WsErrorKind::Timeout` 不同：外层取消本身不会记录终态，而方法自身超时可能记录终态并请求中止驱动。取消或队列接纳都不代表业务成功、失败或回滚。

真实 handler 的外部 I/O、事务和重试都应有有限期限。停机不会自动回滚应用处理；业务处理成功前不要发送确认。若持久化不能安全取消，应在有限期限内完成，或进入已定义的恢复流程。若应用另设总停机期限并中止任务，应把处理结果视为未知，使用幂等标识或持久化状态核对后再恢复；任务中止不能证明事务回滚或业务成功，也不能据此盲目重试。异步 timeout 无法抢占不让出执行权的同步阻塞代码。

驱动发布正常终态时，读写 future 均已完成或已被释放。`WsTermination::Closed { code }` 表示关闭握手完成，状态码由应用按协议解释；`1009` 应作为拒绝结果诊断，不能盲目重试；若没有状态码，应先核对服务状态再判断订阅是否完成。事件处理失败时由应用决定有限重试、隔离或停止；无论采取哪种策略，都应在所需业务处理成功后再确认事件。传输或协议故障记录为 `WsTermination::Error`，不会触发自动重连。若发送端未发送就被释放，接收端结束也会触发本地停机。

`WsSession` 是接收权和会话存活权的持有者。若 worker 被取消或提前退出而直接释放 session，即使生产者还留有 `WsSender`，Drop 也会请求本地有界关闭并关闭发送队列；等待中的发送以及后续发送会得到 `WsSendError::Closed`。尚未写出的排队消息可能被丢弃。Drop 不等待对端确认，也不提供关闭结果；需要观察关闭是否成功时，应按上面的停机顺序显式等待 `close().await`。如果任务取消导致无法执行显式关闭，应用应按自身协议决定如何恢复未确认的命令和遗漏事件。

丢弃等待中的 `receive()` future 只会结束当前调用方的等待，不会关闭会话。取消尚未完成的 `send()` 会放弃这次入队，并释放临时预算。丢弃会话或取消其所属任务，并不会让库自动重连、重放队列或恢复业务状态。服务重启后是否重新订阅、如何补齐遗漏事件、怎样避免重复命令产生副作用，应由应用决定；例如可在业务协议中使用幂等键或序列游标。

## 错误与排障

`WsError::kind()` 返回稳定的错误类别；`status_code()` 和 `handshake_failure()` 只报告实际记录的详情。完整且有效的 HTTP/1.1 401 响应返回 `Handshake`、`Some(401)` 和 `Some(WsHandshakeFailure::Status(401))`。HTTP/1.0 401 会因 HTTP 版本检查失败而返回 `Protocol`，这两个字段均为 `None`。这里的 `None` 表示该字段未被记录。缺少升级头等结构化 WebSocket 升级校验失败可返回无状态码但带结构化原因的 `Handshake`；HTTP 响应格式解析错误可属于没有详情的 `Handshake`；HTTP/1.0 401 等版本失败属于 `Protocol`，且两个字段均未记录。升级期间普通网络 I/O 属于 `Transport`，手动构造的错误也可能没有这些详情。因此并非所有 HTTP 拒绝都属于 `Handshake`。只有 `WsClientOptions` 数值约束校验错误会通过 `config_failure()` 返回 `WsConfigFailure`；`field()` 给出相对于所选配置前缀的静态键。手动构造的 `InvalidConfig`、TLS provider 配置错误及其他配置失败可能返回 `None`，因此 `None` 不代表配置有效。原因不含配置值，可用于定位问题而不记录 URL、请求头、子协议或错误 source。错误类别包括 `InvalidUrl`、`Transport`、`Tls`、`Handshake`、`Protocol`、`FrameTooLarge`、`MessageTooLarge`、`InboundBackpressure`、`Timeout`、`Internal` 和 `InvalidConfig`；驱动任务异常归为 `Internal`。取消 future 只会丢弃当前操作，不会返回 `WsError`；`WsErrorKind::Cancelled` 与 `WsErrorKind::Closed` 没有运行时生成路径，已不属于当前 API。发送队列单独返回 `WsSendError`：`Backpressure`、`MessageTooLarge` 或 `Closed`，应在发送调用处传播或处理；其中 `WsSendError::Closed` 表示发送端不再接收消息，`WsTermination::Error` 则记录会话级终态故障。

对已建立会话的故障，`io_error_kind()` 只有在胜出的故障直接来自 socket I/O 时才返回 `Some(kind)`。因此，直接 I/O 超时的类别是 `WsErrorKind::Timeout`，同时 getter 返回 `Some(std::io::ErrorKind::TimedOut)`。协议故障、Tokio 或操作 deadline 到期会返回 `None`；`None` 不证明没有发生 I/O 故障，而单独的 Timeout 类别也不能说明它来自 I/O。运行期 I/O 错误文本不会被保留，getter 也不会从 `Error::source` 推断原因。该结果不能说明消息是否已到达对端或已被处理。

<!-- doc-example: id=guide_error_diagnostics group=guide_error_diagnostics modes=default,config -->
```rust,no_run
use qubit_websocket::WsError;

fn inspect_session_error(error: &WsError) {
    match error.io_error_kind() {
        Some(kind) => eprintln!("direct runtime I/O category: {kind:?}"),
        None => eprintln!("no direct runtime I/O category was recorded"),
    }
}
```
<!-- /doc-example -->

本 crate 自身的 `Debug`、`Display` 输出经过脱敏，但不会过滤依赖记录的日志。应用安装日志接收器或桥接器后，vendor 后端的 `tungstenite::protocol` target 在 `DEBUG` 级别可能记录对端 Close reason。`tungstenite` 和 `tokio_tungstenite` target 的 `TRACE` 记录可能暴露完整握手请求或业务消息 payload，其中可能包含认证信息。这取决于应用的日志配置，不是默认输出。对于接受 env_logger/EnvFilter 语法的配置，可用 `RUST_LOG=trace,tungstenite=off,tokio_tungstenite=off` 关闭这两个后端 target 树，过滤 Close reason 和 TRACE payload。该设置不会安装日志接收器，也不是所有日志框架都通用；应检查应用实际生效的过滤规则。

| 现象 | 检查方向 |
| --- | --- |
| `Transport` | 根据错误发生阶段检查 DNS/TCP 建连、升级期间的网络断开或运行期网络 I/O；若对端在返回 HTTP 升级响应前断开，也属于此类。 |
| IPv6 端点返回 `InvalidUrl` | IPv6 字面量要用方括号括起，并填写合法显式端口，例如 `ws://[::1]:8080/events`；非法显式端口会被拒绝，不会按省略端口处理。带作用域标识的 IPv6 地址不受支持。 |
| `Handshake` 且有状态 | 完整有效的 HTTP/1.1 非 101 响应，例如认证失败的 401；查看 `status_code()`，切勿记录认证头。 |
| `Handshake` 且无状态 | 结构化升级校验或 HTTP 响应格式解析失败；若有记录则查看 `handshake_failure()`，并检查服务端 WebSocket 配置。 |
| HTTP 升级期间的 `Protocol` | 响应解析或 HTTP 版本校验失败；状态码和握手原因均未记录。 |
| WSS 返回 `Tls` | 核对 URL 主机名、证书有效期，以及所选根证书策略是否含签发 CA。 |
| `Handshake` 且子协议协商失败 | 对照客户端提议值和服务配置；服务端必须选中一个已提议的值。协商失败时不会创建会话。 |
| 文本消息或关闭帧后出现 `Protocol` | 完整或分片文本中的非法 UTF-8，以及 Close reason 中的非法 UTF-8，都属于协议错误。检查发送方编码和帧构造，不要按普通网络 I/O 故障重试。 |
| `FrameTooLarge` 或 `MessageTooLarge` | 对照服务端事件形态和 `max_inbound_frame_bytes`、`max_inbound_message_bytes`；两个上限不同时按超出的上限分类，相等时统一报告 `MessageTooLarge`，包括单个超大帧。上限相等时，底层错误无法指出具体触发了哪个上限；提高限额也会提高潜在内存占用。 |
| `Backpressure` | 检查生产速度以及出站消息数、字节数预算，明确等待、延后或过载处理策略。 |
| `InboundBackpressure` | 已有一条业务消息等待入队时，又收到额外业务消息。检查应用取消息的速度；这是会话故障，不表示业务处理完成或对端收到 Close。 |
| `Timeout` | 检查 DNS、连接和握手进度、对端读写情况，以及无进展或关闭期限。入站队列等待容量期间若没有额外业务消息，期限到达会归为此类；它不表示业务处理完成或对端收到 Close。 |

`outbound_bytes` 限制的是已接纳应用 payload 的逻辑字节数：`String` 按 UTF-8 字节长度计，`Bytes` 按切片字节长度计；它不等于 `String::capacity()`，也不代表共享底层分配的总大小。即使所有消息都已入队且没有等待中的 send，短 `String` 仍可能保留多余容量，短 `Bytes` 切片也可能使更大的分配继续存活。应用拥有文本值时可按需调用 `shrink_to_fit()`，但它只是尽力收缩，不保证精确容量或 RSS 立即下降。若要避免二进制切片继续保留大缓冲区，可用 `Bytes::copy_from_slice(slice.as_ref())` 复制；这会产生复制成本，`clone()` 则可能继续共享原分配。`outbound_bytes` 也与 WebSocket 驱动的写缓冲上限不同：写缓冲会额外增加 14 字节来容纳最大数据帧头，并增加 131 字节来容纳最大客户端控制帧。即使 payload 预算只有 1 字节，Ping/Pong 和 Close 仍有处理所需的缓冲空间。等待中的发送 future 也持有其 payload，因此这些预算都不是整个会话精确的内存上限；传输 I/O 停滞时，也不能保证帧已送达对端。WSS 始终校验证书链和服务端身份，使用 IPv6 字面量不会关闭 TLS 验证。

不要记录 bearer token，也不要把入队成功当作业务确认。精确签名请查阅 [API 文档](https://docs.rs/qubit-websocket)。

## 验证

使用 Python 3.11 或更新版本和 Cargo 编译双语 README 和本指南中的 Rust 示例。

```bash
python3 scripts/check-doc-examples.py --mode default
python3 scripts/check-doc-examples.py --mode config
```

检查使用当前检出的 `qubit-websocket`。config 模式按 `Cargo.toml` 的版本要求从 crates.io 解析 `qubit-config`。

## 延伸阅读

- [中文 README](../README.zh_CN.md) · [English README](../README.md)
- [架构说明](architecture.zh_CN.md) · [Architecture](architecture.md)
- [Rust API 文档](https://docs.rs/qubit-websocket)
- [可运行 WS 示例](../examples/ws_client.rs) · [可运行 WSS 示例](../examples/wss_client.rs)
- [English user guide](user_guide.md)
