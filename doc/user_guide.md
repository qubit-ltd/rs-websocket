# User guide

This guide covers `qubit-websocket` ^0.5 for Rust service developers who need to consume events from an existing WebSocket endpoint. The running scenario is a worker subscribing to a job-progress stream, forwarding events to application logic, and stopping cleanly during shutdown. The library handles the connection, protocol I/O, bounded queues, and terminal state; your service defines authentication policy, event decoding, persistence, acknowledgements, and reconnect decisions.

Start with the [README quick start](../README.md#quick-start) for the shortest path. This guide expands that flow into production integration choices. A server must already be running; the repository's [`ws_client`](../examples/ws_client.rs) and [`wss_client`](../examples/wss_client.rs) are runnable client examples, not servers.

## Consumer handshake dependency compatibility

The registry dependency `tungstenite` 0.30.0 used by the handshake stack rejects some valid `Connection` response forms (comma-separated tokens and duplicate fields when the first value lacks `Upgrade`). A root-level patch is required in an application that must accept these forms; Cargo patches are not inherited from dependencies. Add this to the application workspace root manifest, alongside its other dependencies:

```toml
[dependencies]
qubit-websocket = "^0.5"

[patch.crates-io]
tungstenite = { git = "https://github.com/qubit-ltd/tungstenite-rs", rev = "b24a4442be0247a71fe9ee4e520eb483ac1b2873" }
```

Update and inspect the lockfile, then run the application's handshake tests:

```bash
cargo update -p tungstenite
cargo tree -i tungstenite
cargo test --locked
```

If the tree contains multiple `tungstenite` versions, use Cargo's exact package specification from its output when updating or inspecting; avoid updating the whole dependency graph. Check that the relevant `tokio-tungstenite` edge resolves through the patched fork, and review the resulting `Cargo.lock`. This root patch can also affect other dependencies in the application that share `tungstenite`, so validate the complete dependency graph and its tests.

A rejected peer response is reported as a structured handshake error before a session exists. Diagnose the response headers and resolved dependency source rather than treating it as a session or queue failure. In the real independent-consumer probe below, `patched` success verifies the fork path, `baseline` success means the historical registry limitation was reproduced, and `current` checks current registry behavior (which may fail while that limitation remains). `--websocket` and `--output` require absolute paths:

```bash
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-patched --mode patched
python3 scripts/check-consumer-registry.py --websocket "$PWD" --output /tmp/qubit-websocket-consumer-baseline --mode baseline
```

For an unpacked crate, pass its absolute directory as `--websocket`; packaged probes can take the original test source explicitly:

```bash
python3 scripts/check-consumer-registry.py --websocket /absolute/path/to/unpacked/qubit-websocket --test-source /absolute/path/to/handshake_tests.rs --output /tmp/qubit-websocket-package-patched --mode patched
```

The `patched` source and unpacked-package paths have been verified to pass, and `baseline` reproduces the registry limitation. This probe evidence does not characterize arbitrary application servers.

## Prepare a service client

Add the client and the types used to construct headers and TLS trust stores as direct dependencies. Use the same Rust toolchain as the crate (Rust 1.100.1 or newer):

```toml
[dependencies]
qubit-websocket = "^0.5"
tokio = { version = "1.53", features = ["macros", "rt-multi-thread", "sync", "time"] }
http = "1.5"
rustls = "0.23"
```

Both `connect()` and `connect_with()` require a Tokio runtime with I/O and time drivers enabled. The dependency features above provide the relevant Tokio APIs; the runtime must also enable the drivers. For a manually built runtime, use `tokio::runtime::Builder::new_current_thread().enable_all().build()?`, or enable both `enable_io()` and `enable_time()`. Calling a connect method without either driver can panic. Polling an active `session.close()` requires the caller's time driver and can panic if it is missing.

The following belongs in the worker module that owns the upstream subscription. The endpoint must accept `subscribe:job-42`; replace that application-specific value with your server's documented request. A successful connection returns HTTP status 101 and exposes the negotiated subprotocol, if any. A connection failure is returned as `WsError` before a session exists.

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
    println!("upgrade status: {}", session.response_status_code());
    println!("selected protocol: {:?}", session.selected_subprotocol());
    session
        .send(WsMessage::Text("subscribe:job-42".to_owned()))
        .await?;
    // The receive_events helper below waits for either an event or shutdown.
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
    // Decode and persist the event, then send any application-level acknowledgement.
    // Return Ok(()) only after those business steps have completed successfully.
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
                    eprintln!("application could not process the event: {error}");
                    processing_failure = Some(error);
                    break;
                }
            }
            Some(Ok(WsMessage::Binary(bytes))) => println!("binary event: {} bytes", bytes.len()),
            Some(Err(error)) => {
                eprintln!("stream ended with {:?}; apply the service's existing recovery policy", error.kind());
                break;
            }
            None => break,
        }
    }
    let close_result = session.close().await;
    match session.termination() {
        Some(qubit_websocket::WsTermination::Closed { code: Some(1000) }) => {
            println!("protocol closed normally; confirm subscription completion from a service-defined event or durable state");
        }
        Some(qubit_websocket::WsTermination::Closed { code: Some(1009) }) => {
            eprintln!("peer rejected a message as too large; record it, stop this subscription, and adjust the request or payload before deciding whether to retry");
        }
        Some(qubit_websocket::WsTermination::Closed { code: None }) => {
            eprintln!("peer omitted a close code; mark the outcome unknown and reconcile before treating the subscription as complete");
        }
        Some(qubit_websocket::WsTermination::Closed { code }) => {
            eprintln!("protocol close completed with application-defined code {code:?}");
        }
        Some(qubit_websocket::WsTermination::Error { kind }) => eprintln!("terminal failure: {kind:?}"),
        None => eprintln!("no terminal state yet"),
    }
    // A successful close result confirms protocol shutdown, not business completion.
    match (processing_failure, close_result) {
        (None, Ok(())) => Ok(()),
        (Some(processing), Ok(())) => Err(Box::new(processing)),
        (None, Err(close)) => Err(Box::new(close)),
        (Some(processing), Err(close)) => {
            eprintln!("close also failed: {:?}", close.kind());
            Err(Box::new(processing))
        }
    }
}
```

Treat tokens as secrets: do not log headers or include credentials in endpoint URLs. `connect_with(url, headers)` supplies headers for one connection; these override same-named defaults set with `WsClientBuilder::headers`. A `HeaderMap` can contain multiple values for one name, and all values from the later source replace the complete default group for that name. A complete valid HTTP/1.1 401 response to a missing or invalid token is a `Handshake` error with `status_code() == Some(401)` and `handshake_failure() == Some(WsHandshakeFailure::Status(401))`. An HTTP/1.0 401 fails version validation as `Protocol`, with neither detail recorded; ordinary network I/O during upgrade is `Transport`. `None` means the corresponding detail was not recorded. Subprotocols are ordered offers. If the client offers one or more, the server must select one of those values or the handshake fails before a session exists. After a successful connection, `selected_subprotocol()` returns `None` when the client made no offer.

The `send()` call above returns its original `WsSendError` to the worker caller if queue admission fails. Handle `Backpressure`, `MessageTooLarge`, or `Closed` according to the service policy; these queue errors are separate from a session's terminal `WsError`. A successful return means only that the queue accepted the message.

When the reader observes peer Close or finishes with an error, outbound admission closes before the writer completes its bounded close action. New sends and sends waiting for capacity return `Closed`. A send admitted before that boundary may still be dropped if it has not started writing, so successful admission is not a delivery guarantee. Previously accepted inbound messages remain readable before the single terminal result.

`handle_job_event(&str) -> Result<(), AppError>` is an application-owned boundary. The placeholder handler above returns immediately; replace it with the service's decoding, persistence, and any required business acknowledgement. Bound its external I/O and transaction duration, and cap retries with a finite policy. Return success and acknowledge the event only after required processing succeeds. This example stops processing when the handler returns `AppError` and closes the WebSocket. If processing and close both fail, it returns the original application error and prints the close error kind for diagnosis; this output is not persistent storage. A production worker may instead retry within a limit, quarantine the event, or stop the service. Shutdown does not roll back an application transaction.

## Load client settings from config

The optional `config` feature lets the application create a builder from a `qubit_config::Config` subtree. The app's direct `qubit-config` dependency and the dependency resolved by `qubit-websocket` must have the same Cargo package identity and source, or their `Config` types will not match. For sibling checkouts, use `app/`, `rs-websocket/`, and `rs-config`:

```text
workspace/
├── app/
├── rs-websocket/
└── rs-config/
```

Use these paths from `app/Cargo.toml`:

```toml
[dependencies]
qubit-websocket = { path = "../rs-websocket", version = "^0.5", features = ["config"] }
qubit-config = { path = "../rs-config", version = "^0.17", default-features = false }

[patch.crates-io]
tungstenite = { path = "../rs-websocket/vendor/tungstenite" }
```

The root patch selects the vendored handshake fix. With published `qubit-websocket`, both dependencies must resolve `qubit-config` from the same published source and package identity. See the [English README](../README.md) and [Chinese configuration guide](user_guide.zh_CN.md#从配置读取客户端设置). When migrating from 0.2, update the direct dependency and imports of these types; the `from_config` call form and supported configuration keys remain the same.

The application chooses the prefix. `websocket` is only an example; a service may use `service.websocket`, or an empty prefix to select the root configuration. The selected subtree must contain at least one property.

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

The stable relative key names are defined once in `qubit_websocket::config_keys`:

| Constant | Relative key | Value |
| --- | --- | --- |
| `CONNECT_TIMEOUT_MS` | `connect_timeout_ms` | `u64`, milliseconds |
| `HANDSHAKE_TIMEOUT_MS` | `handshake_timeout_ms` | `u64`, milliseconds |
| `SUBPROTOCOLS` | `subprotocols` | `Vec<String>` |
| `MAX_INBOUND_FRAME_BYTES` | `limits.max_inbound_frame_bytes` | `usize`, bytes |
| `MAX_INBOUND_MESSAGE_BYTES` | `limits.max_inbound_message_bytes` | `usize`, bytes |
| `INBOUND_MESSAGES` | `limits.inbound_messages` | `usize`, messages |
| `INBOUND_BYTES` | `limits.inbound_bytes` | `usize`, bytes |
| `OUTBOUND_MESSAGES` | `limits.outbound_messages` | `usize`, messages |
| `OUTBOUND_BYTES` | `limits.outbound_bytes` | `usize`, bytes |
| `NO_PROGRESS_TIMEOUT_MS` | `limits.no_progress_timeout_ms` | `u64`, milliseconds |
| `CLOSE_TIMEOUT_MS` | `limits.close_timeout_ms` | `u64`, milliseconds |

Omitted keys retain the builder's current defaults. Invalid paths, an absent or empty selected subtree, unknown properties, and value conversion errors are returned as `ConfigError` with configuration path context. A configured zero or inconsistent limits remain intact until `build()`, which reports `WsErrorKind::InvalidConfig` and, for numeric option validation, a `WsConfigFailure`. `failure.field()` returns a static key relative to the selected prefix; it does not include the configured value. The adapter performs no network I/O. It does not load request headers, TLS trust roots, or a URL: provide headers and trust roots through the builder methods, and pass the URL to `connect` for each connection.

## Choose TLS trust roots

`WsClientBuilder` defaults to `WsTrustRoots::Default`: standard WebPKI roots are used. This is the usual choice for public service certificates. For a private CA, prepare a `rustls::RootCertStore` from certificates your application has loaded and choose one of these policies:

| Policy | Builder call | Trust behavior |
| --- | --- | --- |
| Default | no certificate method | Standard WebPKI roots. |
| Additional | `.root_certificates(roots)` | Standard roots plus supplied roots. |
| Exclusive | `.exclusive_root_certificates(roots)` | Only supplied roots. |

The following is a builder fragment for the connection setup above. `roots` must already contain the CA certificate for the endpoint; load and validate that certificate using your application's certificate provisioning code. With `Additional`, either standard roots or the supplied root can validate the peer. With `Exclusive`, a peer chain outside `roots` fails with `WsErrorKind::Tls`; there is no fallback to plaintext.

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

Use `.root_certificates(roots)` instead when public roots should continue to work alongside a private CA. The distinction matters during certificate rotation and for endpoints whose chain is issued by a public authority.

## Choose a rustls crypto provider

Plain `ws://` connections do not initialize TLS. For `wss://`, each built client lazily creates and reuses its TLS configuration and session-resumption state; clones of that client share it, while independently built clients keep separate trust policies and TLS state. This can allow TLS session resumption when the server supports it. The client uses a rustls provider already installed by the application. If none is installed, it uses an aws-lc fallback without changing the process default. If a provider is installed after a fallback configuration was created, the next WSS connection replaces that configuration for the installed provider. An installed provider that cannot supply a safe protocol version returns `WsErrorKind::InvalidConfig`; certificate and hostname verification remain enabled.

Applications that require ring or a custom provider should install it during application startup, before the first WSS connection. The WebSocket client no longer installs a process-wide provider as a side effect of connecting. Install the provider explicitly with rustls's `CryptoProvider::install_default()` and handle its result.

TLS session resumption applies only to later TLS handshakes; it does not reconnect a dropped WebSocket session, replay messages, or guarantee delivery.

## Consume the event stream

The `receive_events` helper in the worker setup above handles the stream after the subscription send. Each returned `WsMessage` is an application event for your decoder. The sample calls the application-owned `handle_job_event`; replace its placeholder body with the service's decoding and persistence logic. It must return `Ok(())` only after required business processing and any business acknowledgement have completed. A successful `receive()` only says a message was read from the bounded inbound queue. If the shutdown arm wins `select!`, messages still queued for `receive()` may remain unprocessed; stop the worker only after the service's producer and completion policy allows it.

When the close handshake completes, `receive()` returns `None` and `termination()` reports `Closed { code }`. The code is the peer's original status and is interpreted by the application: `Some(1000)` means normal protocol closure only, not that the subscription completed; confirm business completion through a service-defined completion event or a durable state that can be checked. `Some(1009)` should record a size rejection and stop blind retries; `None` requires reconciliation against the service protocol. An error is yielded once as `Some(Err(error))`, after which receive returns `None`, and the snapshot reports `Error { kind }`. `close()` initiates a bounded close handshake and is safe to call repeatedly. `Ok(())` means protocol shutdown completed, including a completed `1009` handshake; it does not mean the subscription succeeded. A failed close reply returns an error, and `close()` can also return a terminal error or `Timeout`; handle that result as part of worker shutdown. These example prints do not represent persistence or business acknowledgement.

The service creates the channel and owns its sender and the task handle. Pass the receiver into `subscribe`. `run_worker` observes both the worker and the service shutdown future: if the worker ends first, its result is returned immediately; if shutdown arrives first, the helper sends the one-shot signal and awaits the worker so its `close()` result is observed. A successful worker result reports this worker's processing and protocol shutdown outcome; it does not by itself prove subscription completion:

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
        // This future resolves after producers stop and service shutdown begins.
        _ = stop_producers_and_wait => {}
    }
    let _ = shutdown_tx.send(());
    worker.await??;
    Ok(())
}
```

If the sender is dropped without sending, the receiver also completes and the worker takes the same close path. The host should stop producers and send the signal only after they finish. The shutdown arm and `session.receive()` can both be ready; if the shutdown arm wins, the loop exits without draining messages that remain queued. Local shutdown then calls `close()`, and a peer `1000` response confirms normal protocol closure only. Confirm subscription completion through a service-defined business event or checkable durable state, and account for any messages left unprocessed at shutdown. A terminal error is yielded once and recorded as `WsTermination::Error`. If the peer does not complete the bounded handshake in time, the worker reports `WsErrorKind::Timeout`; a previously recorded terminal error may also be returned. Queue admission is not a peer or business acknowledgement.

Connect the subscription function to the worker helper by moving the token into the closure. The host service owns the matching one-shot sender and signals shutdown after stopping producers and waiting for them. If the worker ends first, the helper returns its result without waiting for that signal:

<!-- doc-example: id=guide_run_subscription group=guide_subscription modes=default,config -->
```rust,no_run
async fn run_subscription(
    token: String,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_worker(
        move |shutdown| async move { subscribe(&token, shutdown).await },
        async move {
            // The host sends this signal after stopping producers and waiting for them.
            let _ = shutdown.await;
        },
    )
    .await
}
```

## Share outbound work safely

A worker may have several producers sending commands over one session. Clone `WsSender` and give each producer its own clone; all clones share the session's outbound message and byte budgets. The following belongs in the worker's producer setup, after `session` has connected. Both tasks need a Tokio runtime. Each successful send means queue admission only, so correlate important commands with application-level acknowledgements from the event stream.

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

The helper waits for both producer tasks and returns either a task failure (`JoinError`) or a failed queue admission (`WsSendError`) to its caller. A `WsSendError` means the message was not enqueued; the caller must choose whether to retry, defer, or apply an overload policy.

Use `try_send_recoverable` when the application may need the rejected message. The older `try_send` and `send` return only `WsSendError`; on failure, their owned message is dropped. The recoverable methods return a `WsSendFailure` containing both the reason and original message without cloning it.

## Recover a message rejected by the outbound queue

For a command that must not be discarded on temporary backpressure, try immediate admission and, if the queue is full, move the message into one capacity wait. Put this helper beside the worker's producer logic; the caller still owns the policy for other failures.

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

`enqueue_command` waits at most once after `Backpressure`. Its caller should consume the returned failure promptly: handle `Closed` through the service's shutdown or session-recovery path, and handle `MessageTooLarge` by rejecting or rebuilding the command according to application rules. Do not keep accumulating failed messages or automatically reconnect and replay them. If this `send_recoverable` future is cancelled while waiting, its message is dropped and no failure value can be recovered. Either method's `Ok(())` means queue admission only, not network delivery or a business acknowledgement.

Use `try_send` when a producer must not wait: `Backpressure` means admitted messages leave insufficient message-count or byte capacity, `MessageTooLarge` means the message exceeds the configured outbound byte budget, and `Closed` means the session no longer accepts messages. A closed session takes priority, so an oversized message sent after closure returns `Closed`; `MessageTooLarge` applies while the session is open. `send` waits until both budgets are available and reserves neither while waiting. A smaller message may therefore be admitted before an older, larger waiter; concurrent waiters have no strict FIFO or starvation guarantee. Admitted messages keep consuming capacity while queued and while being written. A pending future still holds its payload, so the queue budget is not a total memory limit. Cancelling a pending legacy `send()` drops that attempt without consuming queue capacity; cancelling `send_recoverable()` also drops its message and cannot return it to the caller. Neither method guarantees network delivery. Choose the response to `Backpressure` by message meaning: defer or coalesce replaceable status updates, but wait with `send()` or report overload for a command that must be delivered. Do not silently discard a non-repeatable command or spin on `try_send()`.

The `WsSession` owns session liveness. If it is dropped, it requests bounded local shutdown and closes both queues even if producer tasks still hold cloned `WsSender`s. Those clones then receive `WsSendError::Closed`; messages that were queued but not yet written may be discarded. Drop does not expose the close result or establish that the peer confirmed it. During planned shutdown, stop producers and await their completion first, then explicitly call `session.close().await`, record its result, and finally let the session drop. This ordering gives the service a close outcome without racing new sends against shutdown.

## Set budgets and respond to backpressure

`WsSessionLimits::default()` allows 1 MiB per inbound frame, 4 MiB per reassembled inbound message, 64 queued messages and 4 MiB of payload on each queue, a 30 second no-progress timeout, and a 5 second close timeout. Configure these limits from expected event sizes and the worker's memory budget. The frame limit cannot exceed the message limit, and the inbound message limit cannot exceed `inbound_bytes`; invalid or zero settings make `build()` return `WsErrorKind::InvalidConfig`.

Connection, handshake, no-progress, and close timeouts must be non-zero and representable by the runtime clock. `Duration::MAX` is not a way to disable a timeout; use a finite duration supported by the runtime.

Connection timing has two stages: `connect_timeout` covers DNS resolution and TCP connection. `handshake_timeout` covers the HTTP upgrade; for WSS, it also covers TLS configuration waiting and construction and TLS negotiation. Configuration construction runs on a blocking worker, so it does not block the async executor. Submitted work may finish after timeout or cancellation, but it retains only the client cache and never the TCP socket. Runtime scheduling means the configured timeout sum is not a strict wall-clock bound. This requires no source migration, though a cold WSS connection may now reach the configured timeout sooner because configuration time counts. Plain `ws://` does not initialize TLS.

This belongs in the worker's client construction. The values below reduce queue capacity for a small event consumer; they are examples to tune from service measurements, not universal recommendations. The observable result is that a full outbound queue makes `try_send` return `Backpressure`, while `send` waits until capacity becomes available or the session closes.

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

`no_progress_timeout` bounds waiting for inbound queue capacity, an application message write, and the related flush. It does not bound a normal idle read or an unfinished frame, and the library does not actively probe peer liveness. If the application needs a response deadline, wrap the receive operation and interpret that deadline according to the business protocol:

<!-- doc-example: id=guide_deadline group=guide_deadline modes=default,config -->
```rust,no_run
async fn receive_with_application_deadline(
    session: &mut qubit_websocket::WsSession,
) -> Result<Option<Result<qubit_websocket::WsMessage, qubit_websocket::WsError>>, tokio::time::error::Elapsed> {
    tokio::time::timeout(std::time::Duration::from_secs(60), session.receive()).await
}
```

The outer `Err` means this application's wait expired; it is not a library `WsError` and does not prove the network is disconnected. Cancelling `receive()` leaves the session open. Call and await `session.close()` when the application intends to close it. This deadline does not add heartbeats, reconnects, or reliable delivery.

Inbound capacity is released as the application removes messages through `receive`. While a message is waiting for a full queue, the driver keeps polling control frames and retains at most that one waiting message. If capacity returns, the message is queued. If another application message arrives first, the session ends with `WsErrorKind::InboundBackpressure`; if no extra application data arrives, expiry of `no_progress_timeout` ends it with `WsErrorKind::Timeout`. Both paths attempt a WebSocket `1013` Close, but a failed write cannot guarantee that the peer sees it. These are session failures, not business acknowledgements. Diagnose `InboundBackpressure` by checking whether the application drains messages fast enough for the incoming rate; diagnose `Timeout` by checking the configured wait and whether capacity made progress. Outbound capacity remains reserved while messages are queued or being written. `WsSendError::Backpressure` means admitted messages leave insufficient capacity; waiting `send` calls reserve neither budget, so a smaller message may be admitted before a larger waiter and concurrent waiters have no strict FIFO or starvation guarantee. Do not spin on `try_send`; it does not wait for capacity.

## Shutdown, cancellation, and recovery

During graceful service shutdown, stop producers and wait for them to finish, send the one-shot shutdown signal, then await the worker task. These stages have separate boundaries:

| Stage | Boundary |
| --- | --- |
| DNS/TCP connection and TLS/HTTP upgrade | The library's connection and handshake settings apply. The shutdown signal does not automatically cancel a connection attempt already being awaited by this example. |
| Queue admission | `send()` waits for capacity; `close_timeout` does not limit that wait. The application chooses when to stop or bound producers. |
| `handle_job_event().await` | The application owns its I/O, transaction, and retry limits. The loop checks shutdown again only after the current handler returns. |
| WebSocket close | `close_timeout` bounds the close operation, not the worker's full shutdown. If it expires, close requests driver abort and returns `WsErrorKind::Timeout`; this does not promise that the outer driver task has already been joined. |
| Host waiting for the worker | `worker.await` has no total deadline by itself. The host must choose its own shutdown policy. |

Creating the `close()` future does not start shutdown; the async method must be polled. If it is cancelled while waiting for the close gate, that call has not published a local close request. Once the local close request is published, cancelling the caller's wait does not undo shutdown or reopen outbound admission. The driver continues its close procedure, and queued messages not yet written may be discarded. If the application retains the session, it can call `close()` again to await the outcome. A retry without a cached result computes a new caller-side wait deadline after acquiring the gate; this does not restart protocol-close deadlines already established by the driver, which may already have terminated or timed out. An outer timeout that cancels `close()` is different from `close()` returning `WsErrorKind::Timeout`: the outer cancellation alone does not record a terminal result, while the method's own timeout can record one and request driver abort. Neither cancellation nor queue admission reports business success, failure, or rollback.

Give real handler I/O, transactions, and retries finite limits. Shutdown does not automatically roll back application work, and do not send a business acknowledgement before processing succeeds. If persistence cannot be cancelled safely, let it finish within a bound or enter a defined recovery flow. If the application sets a total shutdown deadline and aborts the task, treat its processing result as unknown: reconcile using an idempotency key or persisted state before resuming. Task abort does not prove rollback, success, or that blind retry is safe. An async timeout also cannot preempt synchronous blocking code that does not yield to the runtime.

When the driver publishes a normal terminal result, its reader and writer futures have completed or been dropped. `WsTermination::Closed { code }` means the close handshake completed; the application interprets the code, so `1009` is not subscription success. Treat `1009` as a rejection to diagnose and adjust rather than blindly retrying; if the code is absent, reconcile service state before marking the subscription complete. A transport or protocol failure is recorded as `WsTermination::Error` and does not transparently reconnect. If the one-shot sender is dropped without sending, the receiver completes and the worker takes the same explicit close path.

Dropping a pending `receive()` future only stops that caller's wait; it does not close the session. Cancelling a pending `send()` drops that enqueue attempt and releases any temporary queue reservations. If cancellation or task exit drops the `WsSession`, local shutdown is requested and surviving sender clones become closed; queued-but-unwritten messages may be discarded, and Drop does not report whether the peer confirmed closure. The library does not reconnect, replay queued work, or recover application state. On restart, the application must decide how to re-subscribe, reconcile missed events, and make repeated commands safe (for example, with an application-owned idempotency key or sequence cursor).

## Errors and troubleshooting

`WsError::kind()` gives a stable category; `status_code()` and `handshake_failure()` report only details actually recorded. A complete valid HTTP/1.1 401 response is `Handshake` with `Some(401)` and `Some(WsHandshakeFailure::Status(401))`. An HTTP/1.0 401 fails the HTTP version check and is `Protocol` with both fields `None`. Here `None` means the field was not recorded. Structured WebSocket upgrade validation failures such as missing upgrade headers can be `Handshake` with no status and a structured failure; HTTP response-format parser errors can be `Handshake` without details; HTTP version failures such as HTTP/1.0 401 are `Protocol` with both fields unrecorded. Ordinary network I/O during upgrade is `Transport`, and manually constructed errors may also have no recorded details. Not every HTTP rejection is therefore a `Handshake` error. `config_failure()` returns a `WsConfigFailure` only for numeric `WsClientOptions` validation errors. Its variants identify zero values, size relationships, write-buffer overflow, or a timeout that the runtime clock cannot represent; `field()` returns a static configuration key relative to the selected prefix. A manually created `InvalidConfig`, TLS provider configuration error, or other configuration failure may return `None`, so `None` does not mean the configuration is valid. The reason contains no configured value and can be used without logging URLs, headers, subprotocols, or error sources. Categories include `InvalidUrl`, `Transport`, `Tls`, `Handshake`, `Protocol`, `FrameTooLarge`, `MessageTooLarge`, `InboundBackpressure`, `Timeout`, `Internal`, and `InvalidConfig`. `Transport` covers connection establishment and ordinary network I/O during the HTTP upgrade or an established session; task failures are `Internal`. A complete valid HTTP/1.1 rejection and structured WebSocket upgrade validation failures are `Handshake`; only the former includes a status code. HTTP parse/version failures are `Protocol`, and ordinary network I/O is `Transport`. Cancelling a future drops that operation and does not return a `WsError`; `WsErrorKind::Cancelled` and `WsErrorKind::Closed` have no runtime-producing path and are not variants of the current API. Send queue failures use the separate `WsSendError` categories `Backpressure`, `MessageTooLarge`, and `Closed`; propagate or handle these at the send call site. `WsSendError::Closed` means the sender no longer accepts messages, while `WsTermination::Error` records a session-level terminal failure.

For an established session failure, `io_error_kind()` returns `Some(kind)` only when the selected failure came directly from socket I/O. A direct I/O timeout therefore has category `WsErrorKind::Timeout` and `Some(std::io::ErrorKind::TimedOut)`. Protocol failures and Tokio or operation deadline expirations return `None`; `None` does not prove that no I/O fault occurred, and a timeout category alone does not identify an I/O timeout. Runtime I/O error text is not retained, and this value is not inferred from `Error::source`. The result does not tell you whether a message reached the peer or was processed.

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

This crate's own `Debug` and `Display` output is redacted, but that does not filter dependency logs. With an application-installed log receiver or bridge, the vendored backend can include a peer Close reason in `DEBUG` records from target `tungstenite::protocol`. `TRACE` records from `tungstenite` and `tokio_tungstenite` targets can expose complete handshake requests or business message payloads, including authorization data. This depends on the application's logging setup and is not default output. With logging configurations that accept env_logger/EnvFilter syntax, `RUST_LOG=trace,tungstenite=off,tokio_tungstenite=off` disables both backend target trees, including the Close reason and TRACE payload records. This setting does not install a logger and is not universal across logging frameworks; verify the effective filters in the application's actual logging setup.

| Symptom | Check |
| --- | --- |
| `Transport` | Check DNS/TCP connection setup or ordinary socket I/O. If the peer disconnects while the HTTP upgrade is in progress, this is also `Transport`; inspect network reachability and server availability. |
| `InvalidUrl` for an IPv6 endpoint | Write the literal with brackets and use a valid explicit port, for example `ws://[::1]:8080/events`; an invalid explicit port is rejected rather than treated as an omitted port. Scoped IPv6 literals are unsupported. |
| `Tls` on WSS | URL hostname, certificate validity, and whether the selected trust mode contains the issuing CA. |
| `Handshake` with status | A complete valid HTTP/1.1 non-101 response was parsed (for example 401); inspect `status_code()` without logging credentials. HTTP/1.0 401 is a `Protocol` version failure with no recorded status. |
| `Handshake` without status | A structured upgrade validation failure or HTTP response-format parse error; inspect `handshake_failure()` when present and the endpoint's WebSocket configuration. |
| `Protocol` during HTTP upgrade | Response parsing or HTTP version validation failed; status and handshake failure are unrecorded. |
| `Handshake` with a subprotocol failure | Compare the offered values with server configuration; the server must select one offered value. A session is not created when this negotiation fails. |
| `Protocol` after a text message or close | Invalid UTF-8 in a complete or fragmented text message, or in a Close reason, is a protocol error. Check the sender's text encoding and frame construction; do not retry it as ordinary network I/O. |
| `FrameTooLarge` or `MessageTooLarge` | Compare server event shape with `max_inbound_frame_bytes` and `max_inbound_message_bytes`; distinct limits classify by the exceeded limit, while equal limits report `MessageTooLarge`, including for one oversized frame. The underlying error does not identify the exact trigger when the limits are equal; raising limits also raises potential memory use. |
| `Backpressure` | Check producer rate and whether the outbound count or byte budget is undersized; choose an explicit wait, defer, or overload policy. |
| `InboundBackpressure` | Check whether the application drains inbound messages quickly enough; an additional business message arrived while one message was already waiting for queue admission. This session failure does not confirm processing or peer receipt. |
| `Timeout` | Check DNS/connect/handshake progress, peer reads/writes, and the configured no-progress or close deadline. For inbound queue pressure, this means the wait expired without an extra business message; it does not confirm business processing or peer receipt. |

The `outbound_bytes` setting bounds admitted application payload bytes. Accounting uses UTF-8 byte length for `String` and logical byte length for `Bytes`, not `String::capacity()` or the total size of a shared backing allocation. Even when every message is queued and no send is waiting, a short `String` may retain spare capacity and a short `Bytes` slice may keep a much larger allocation alive. If the application owns a text value, `shrink_to_fit()` may reduce spare capacity, but it is best effort and does not guarantee an exact capacity or an immediate RSS decrease. To stop a binary slice retaining a large backing allocation, copy it with `Bytes::copy_from_slice(slice.as_ref())`; this costs a copy, while `clone()` may continue sharing the allocation. The `outbound_bytes` setting is also separate from the WebSocket driver's write-buffer limit: the latter adds 14 bytes for a maximum data-frame header and 131 bytes for a maximum client control frame. Even with a one-byte payload budget, Ping/Pong and Close processing retain buffer capacity. Waiting send futures also hold their payloads, so these queue and write-buffer budgets are not a precise total session-memory bound, and they cannot guarantee delivery when transport I/O cannot progress. WSS always validates the certificate chain and server identity; using an IPv6 literal does not disable TLS verification.

Never log bearer tokens or assume queue admission is a business acknowledgement. For exact signatures, see the [API docs](https://docs.rs/qubit-websocket).

## Verification

Compile the Rust snippets from the bilingual README and this guide with Python 3.11 or later and Cargo.

```bash
python3 scripts/check-doc-examples.py --mode default
python3 scripts/check-doc-examples.py --mode config
```

The checks use this checkout of `qubit-websocket`. Config mode resolves `qubit-config` from crates.io using the version requirement in `Cargo.toml`.

## Further reading

- [README](../README.md) · [中文 README](../README.zh_CN.md)
- [Architecture](architecture.md) · [架构说明](architecture.zh_CN.md)
- [API documentation](https://docs.rs/qubit-websocket)
- [Runnable WS example](../examples/ws_client.rs) · [runnable WSS example](../examples/wss_client.rs)
- [中文用户指南](user_guide.zh_CN.md)
