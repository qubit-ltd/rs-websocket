// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::error::Error as StdError;
use std::io;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::SinkExt;
use futures_util::StreamExt;
use http::HeaderMap;
use http::Request;
use http::header::HeaderName;
use qubit_websocket::WsClient;
use qubit_websocket::WsError;
use qubit_websocket::WsErrorKind;
use qubit_websocket::WsHandshakeFailure;
use qubit_websocket::WsMessage;
use qubit_websocket::WsSessionLimits;
use rcgen::CertificateParams;
use rcgen::KeyPair;
use rcgen::SanType;
use rcgen::generate_simple_self_signed;
use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::pki_types::PrivateKeyDer;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::spawn;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Error as TungsteniteError;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Message;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn test_invalid_utf8_is_protocol_error() {
    let cases: [(&str, &'static [u8]); 3] = [
        ("text", b"\x81\x01\xff"),
        ("fragmented_text", b"\x01\x01\xc3\x80\x01\x28"),
        ("close_reason", b"\x88\x03\x03\xe8\xff"),
    ];
    for (case, wire) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = spawn(async move {
            let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
            let mut websocket = timeout(TEST_TIMEOUT, accept_async(socket)).await.unwrap().unwrap();
            timeout(TEST_TIMEOUT, websocket.get_mut().write_all(wire))
                .await
                .unwrap()
                .unwrap();
            let close = timeout(TEST_TIMEOUT, websocket.next())
                .await
                .expect("client writes Close after invalid UTF-8")
                .expect("client keeps the connection while the peer withholds acknowledgement")
                .expect("Close frame is valid");
            assert!(
                matches!(close, Message::Close(_)),
                "expected the client's Close, received {close:?}"
            );
            assert!(
                timeout(TEST_TIMEOUT, websocket.next())
                    .await
                    .expect("failed reader releases the WebSocket driver")
                    .is_none(),
                "peer intentionally withholds Close acknowledgement"
            );
        });
        let client = WsClient::builder()
            .limits(WsSessionLimits {
                close_timeout: Duration::from_millis(50),
                ..WsSessionLimits::default()
            })
            .build()
            .unwrap();
        let mut session = timeout(TEST_TIMEOUT, client.connect(&format!("ws://{address}/")))
            .await
            .unwrap()
            .unwrap();
        let result = timeout(TEST_TIMEOUT, session.receive())
            .await
            .unwrap()
            .expect("terminal error must be delivered");
        assert_eq!(result.unwrap_err().kind(), WsErrorKind::Protocol, "{case}");
        assert_eq!(
            session.termination(),
            Some(qubit_websocket::WsTermination::Error {
                kind: WsErrorKind::Protocol,
            }),
            "{case}"
        );
        assert!(timeout(TEST_TIMEOUT, session.receive()).await.unwrap().is_none());
        let error = timeout(TEST_TIMEOUT, session.close()).await.unwrap().unwrap_err();
        assert_eq!(error.kind(), WsErrorKind::Protocol, "{case}");
        timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
    }
}

fn expect_error<T>(result: Result<T, WsError>) -> WsError {
    match result {
        Ok(_) => panic!("expected connection to fail"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn test_ws_connects_to_local_server_and_exchanges_text() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut websocket = accept_async(socket).await.unwrap();
        let message = timeout(TEST_TIMEOUT, websocket.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(message.into_text().unwrap(), "hello");
        websocket.send(Message::Text("world".into())).await.unwrap();
        while let Some(Ok(message)) = websocket.next().await {
            if matches!(message, Message::Close(_)) {
                break;
            }
        }
    });

    let mut session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .unwrap()
    .unwrap();
    session.send(WsMessage::Text("hello".into())).await.unwrap();
    assert!(matches!(
        timeout(TEST_TIMEOUT, session.receive()).await.unwrap(),
        Some(Ok(WsMessage::Text(text))) if text == "world"
    ));
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
// The callback must return tungstenite's full HTTP response on handshake failure.
#[allow(clippy::result_large_err)]
async fn test_connect_with_sends_all_connection_header_values_and_replaces_defaults() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        let mut websocket = accept_hdr_async(socket, |request: &Request<()>, response| {
            let tag_values = request
                .headers()
                .get_all("x-tag")
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(tag_values, ["once-a", "once-b"]);
            assert_eq!(request.headers()["x-trace"], "trace-default");
            Ok(response)
        })
        .await
        .unwrap();
        let _ = timeout(TEST_TIMEOUT, websocket.next()).await;
    });

    let mut defaults = HeaderMap::new();
    defaults.append("x-tag", "default-a".parse().unwrap());
    defaults.append("x-tag", "default-b".parse().unwrap());
    defaults.insert("x-trace", "trace-default".parse().unwrap());
    let client = WsClient::builder().headers(defaults).build().unwrap();
    let mut per_connection = HeaderMap::new();
    per_connection.append("x-tag", "once-a".parse().unwrap());
    per_connection.append("x-tag", "once-b".parse().unwrap());

    let session = timeout(
        TEST_TIMEOUT,
        client.connect_with(&format!("ws://{address}/"), per_connection),
    )
    .await
    .expect("local handshake should finish")
    .expect("local server should accept the handshake");
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_header_capacity_errors_happen_before_tcp_connect() {
    // HeaderMap accepts up to its documented practical maximum. Each source
    // remains valid on its own, while their disjoint merge exceeds that limit.
    const SOURCE_HEADERS: usize = 17_000;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let mut defaults = HeaderMap::new();
    let mut connection = HeaderMap::new();
    for index in 0..SOURCE_HEADERS {
        let default_name = HeaderName::from_bytes(format!("x-default-{index}").as_bytes()).unwrap();
        let connection_name = HeaderName::from_bytes(format!("x-connection-{index}").as_bytes()).unwrap();
        defaults.insert(default_name, "a".parse().unwrap());
        connection.insert(connection_name, "b".parse().unwrap());
    }
    let client = WsClient::builder().headers(defaults).build().unwrap();
    let error = expect_error(client.connect_with(&format!("ws://{address}/"), connection).await);
    assert_eq!(error.kind(), WsErrorKind::InvalidConfig);
    assert!(timeout(Duration::from_millis(100), listener.accept()).await.is_err());

    let mut oversized_defaults = HeaderMap::new();
    let mut accepted_headers = 0;
    let mut capacity_reached = false;
    for index in 0..40_000 {
        let name = HeaderName::from_bytes(format!("x-overflow-{index}").as_bytes()).unwrap();
        if oversized_defaults.try_insert(name, "a".parse().unwrap()).is_err() {
            capacity_reached = true;
            break;
        }
        accepted_headers += 1;
    }
    assert!(capacity_reached, "HeaderMap boundary was not reached");
    assert!(
        accepted_headers > 10_000,
        "unexpected HeaderMap boundary: {accepted_headers}"
    );
    let error = expect_error(
        WsClient::builder()
            .headers(oversized_defaults)
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/"))
            .await,
    );
    assert_eq!(error.kind(), WsErrorKind::InvalidConfig);
    assert!(timeout(Duration::from_millis(100), listener.accept()).await.is_err());
}

fn localhost_test_tls() -> (TlsAcceptor, RootCertStore) {
    let certified = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = certified.cert;
    let private_key = certified.key_pair.serialize_der();
    let mut roots = RootCertStore::empty();
    roots.add(certificate.der().clone()).unwrap();
    let server_config = ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("supported server protocol versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::Pkcs8(private_key.into()),
        )
        .unwrap();
    (TlsAcceptor::from(Arc::new(server_config)), roots)
}

fn ipv6_test_tls(san_ip: &str) -> (TlsAcceptor, RootCertStore) {
    let key_pair = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec![]).unwrap();
    params
        .subject_alt_names
        .push(SanType::IpAddress(san_ip.parse().unwrap()));
    let certificate = params.self_signed(&key_pair).unwrap();
    let private_key = key_pair.serialize_der();
    let mut roots = RootCertStore::empty();
    roots.add(certificate.der().clone()).unwrap();
    let server_config = ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("supported server protocol versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::Pkcs8(private_key.into()),
        )
        .unwrap();
    (TlsAcceptor::from(Arc::new(server_config)), roots)
}

async fn bind_ipv6_loopback_or_skip() -> Option<TcpListener> {
    match TcpListener::bind("[::1]:0").await {
        Ok(listener) => Some(listener),
        Err(error) if matches!(error.kind(), ErrorKind::AddrNotAvailable | ErrorKind::Unsupported) => None,
        Err(error) => panic!("failed to bind IPv6 loopback test listener: {error}"),
    }
}

async fn spawn_test_wss_peer(acceptor: TlsAcceptor) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        if let Ok(tls) = timeout(TEST_TIMEOUT, acceptor.accept(socket)).await.unwrap()
            && let Ok(mut websocket) = accept_async(tls).await
        {
            let _ = timeout(TEST_TIMEOUT, websocket.next()).await;
        }
    });
    (port, peer)
}

#[tokio::test]
async fn test_wss_connects_with_explicitly_trusted_test_ca() {
    let (acceptor, roots) = localhost_test_tls();
    let (port, peer) = spawn_test_wss_peer(acceptor).await;
    let client = WsClient::builder().root_certificates(roots).build().unwrap();
    let session = timeout(TEST_TIMEOUT, client.connect(&format!("wss://localhost:{port}/")))
        .await
        .expect("trusted local certificate handshake should finish")
        .expect("trusted CA and matching DNS name should connect");
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

trait LocalWebSocketIo: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite> LocalWebSocketIo for T {}

async fn run_local_control_flood(secure: bool) {
    let (acceptor, roots) = localhost_test_tls();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sent_controls, controls_sent) = oneshot::channel();
    let (ready_to_close, close_ready) = oneshot::channel();
    let peer = spawn(async move {
        let scheme = if secure { "wss" } else { "ws" };
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept())
            .await
            .expect("peer accept stage timed out")
            .expect("peer accept stage failed");
        let stream: Box<dyn LocalWebSocketIo + Unpin + Send> = if secure {
            Box::new(
                timeout(TEST_TIMEOUT, acceptor.accept(socket))
                    .await
                    .expect("peer TLS accept stage timed out")
                    .expect("peer TLS accept stage failed"),
            )
        } else {
            Box::new(socket)
        };
        let mut websocket = timeout(TEST_TIMEOUT, accept_async(stream))
            .await
            .expect("peer WebSocket handshake stage timed out")
            .expect("peer WebSocket handshake stage failed");
        let mut sent_ping_payloads = Vec::with_capacity(256);
        for index in 0u16..256 {
            let payload = index.to_be_bytes().to_vec();
            timeout(TEST_TIMEOUT, websocket.send(Message::Ping(payload.clone().into())))
                .await
                .unwrap_or_else(|_| panic!("{scheme} peer timed out sending Ping {index}"))
                .unwrap_or_else(|error| panic!("{scheme} peer failed sending Ping {index}: {error}"));
            sent_ping_payloads.push(payload);
        }
        sent_controls
            .send(())
            .expect("client must remain connected until all Pings are sent");

        let mut matching_pong = None;
        let mut saw_business = false;
        let mut frame_order = Vec::with_capacity(4);
        let mut ready_to_close = Some(ready_to_close);
        loop {
            let message = timeout(TEST_TIMEOUT, websocket.next())
                .await
                .unwrap_or_else(|_| panic!("{scheme} peer read stage timed out before Close"))
                .unwrap_or_else(|| panic!("{scheme} peer disconnected before legal Close"))
                .unwrap_or_else(|error| panic!("{scheme} peer read stage failed: {error}"));
            match message {
                Message::Pong(payload) => {
                    let payload = payload.to_vec();
                    if matching_pong.is_none() && sent_ping_payloads.contains(&payload) {
                        frame_order.push("matching Pong received");
                        matching_pong = Some(payload);
                    }
                }
                Message::Text(text) if text == "control-flood-business" => {
                    if !saw_business {
                        frame_order.push("business frame received");
                        saw_business = true;
                    }
                }
                Message::Close(frame) => {
                    assert!(
                        matching_pong.is_some(),
                        "{scheme} peer received local Close before a matching Pong"
                    );
                    assert!(
                        saw_business,
                        "{scheme} peer received local Close before the business frame"
                    );
                    assert!(
                        frame.is_none(),
                        "{scheme} peer expected a legal empty local Close frame, got {frame:?}"
                    );
                    frame_order.push("legal Close received");
                    timeout(TEST_TIMEOUT, websocket.flush())
                        .await
                        .expect("peer Close response flush stage timed out")
                        .expect("peer Close response flush stage failed");
                    frame_order.push("Close response flushed");
                    break;
                }
                _ => {}
            }
            if matching_pong.is_some()
                && saw_business
                && let Some(sender) = ready_to_close.take()
            {
                sender
                    .send(())
                    .expect("client must await matching Pong and business events before Close");
            }
        }
        (matching_pong, frame_order)
    });
    let builder = if secure {
        WsClient::builder().root_certificates(roots)
    } else {
        WsClient::builder()
    };
    let scheme = if secure { "wss" } else { "ws" };
    let host = if secure {
        format!("localhost:{}", address.port())
    } else {
        address.to_string()
    };
    let mut session = timeout(
        TEST_TIMEOUT,
        builder.build().unwrap().connect(&format!("{scheme}://{host}/")),
    )
    .await
    .unwrap_or_else(|_| panic!("{scheme} client handshake stage timed out"))
    .unwrap_or_else(|error| panic!("{scheme} client handshake stage failed: {error}"));
    timeout(TEST_TIMEOUT, controls_sent)
        .await
        .unwrap_or_else(|_| panic!("{scheme} client timed out waiting for the 256-Ping batch"))
        .expect("peer must finish sending all 256 Pings");
    timeout(
        TEST_TIMEOUT,
        session.send(WsMessage::Text("control-flood-business".into())),
    )
    .await
    .unwrap_or_else(|_| panic!("{scheme} client business send stage timed out"))
    .unwrap_or_else(|error| panic!("{scheme} client business send stage failed: {error}"));
    timeout(TEST_TIMEOUT, close_ready)
        .await
        .unwrap_or_else(|_| panic!("{scheme} client timed out waiting for matching Pong and business"))
        .expect("peer must observe matching Pong and business before local Close");
    timeout(TEST_TIMEOUT, session.close())
        .await
        .unwrap_or_else(|_| panic!("{scheme} client Close handshake stage timed out"))
        .unwrap_or_else(|error| panic!("{scheme} client Close handshake stage failed: {error}"));

    let (matching_pong, frame_order) = timeout(TEST_TIMEOUT, peer)
        .await
        .unwrap_or_else(|_| panic!("{scheme} peer completion stage timed out"))
        .unwrap_or_else(|error| panic!("{scheme} peer task failed: {error}"));
    assert!(
        matching_pong.is_some(),
        "{scheme} peer must observe a Pong payload matching one of its sent Pings"
    );
    assert_eq!(frame_order.len(), 4, "{scheme} peer frame stages: {frame_order:?}");
    assert!(
        frame_order[..2].contains(&"matching Pong received"),
        "{scheme} peer must observe a matching Pong before local Close: {frame_order:?}"
    );
    assert!(
        frame_order[..2].contains(&"business frame received"),
        "{scheme} peer must observe business before local Close: {frame_order:?}"
    );
    assert_eq!(
        frame_order[2], "legal Close received",
        "{scheme} peer frame stages: {frame_order:?}"
    );
    assert_eq!(
        frame_order[3], "Close response flushed",
        "{scheme} peer frame stages: {frame_order:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_control_flood_allows_business_pong_and_close_over_local_ws() {
    run_local_control_flood(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn test_control_flood_allows_business_pong_and_close_over_local_wss() {
    run_local_control_flood(true).await;
}

#[tokio::test]
async fn test_wss_connects_with_exclusive_test_ca() {
    let (acceptor, roots) = localhost_test_tls();
    let (port, peer) = spawn_test_wss_peer(acceptor).await;
    let client = WsClient::builder().exclusive_root_certificates(roots).build().unwrap();
    let session = timeout(TEST_TIMEOUT, client.connect(&format!("wss://localhost:{port}/")))
        .await
        .expect("exclusive trusted local certificate handshake should finish")
        .expect("exclusive test CA and matching DNS name should connect");
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_wss_tls_handshake_stall_times_out_and_releases_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (mut socket, _) = timeout(TEST_TIMEOUT, listener.accept())
            .await
            .expect("client should connect")
            .expect("listener should accept client");
        timeout(TEST_TIMEOUT, async {
            let mut buffer = [0; 1024];
            loop {
                let bytes = socket.read(&mut buffer).await.expect("socket read should succeed");
                if bytes == 0 {
                    break;
                }
            }
        })
        .await
        .expect("client should release the stalled TLS socket");
    });

    let client = WsClient::builder()
        .handshake_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let error = expect_error(
        timeout(TEST_TIMEOUT, client.connect(&format!("wss://{address}/")))
            .await
            .expect("stalled TLS handshake should not exceed the test deadline"),
    );
    assert_eq!(error.kind(), WsErrorKind::Timeout);
    timeout(TEST_TIMEOUT, peer)
        .await
        .expect("peer should observe socket release")
        .expect("peer task should succeed");
}

#[tokio::test]
async fn test_wss_connects_to_ipv6_literal_with_explicitly_trusted_ip_san() {
    let Some(listener) = bind_ipv6_loopback_or_skip().await else {
        return;
    };
    let port = listener.local_addr().unwrap().port();
    let (acceptor, roots) = ipv6_test_tls("::1");
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        let tls = timeout(TEST_TIMEOUT, acceptor.accept(socket)).await.unwrap().unwrap();
        let mut websocket = accept_async(tls).await.unwrap();
        let _ = timeout(TEST_TIMEOUT, websocket.next()).await;
    });

    let client = WsClient::builder().root_certificates(roots).build().unwrap();
    let session = timeout(TEST_TIMEOUT, client.connect(&format!("wss://[::1]:{port}/")))
        .await
        .expect("trusted IPv6 IP SAN TLS handshake should finish")
        .expect("explicitly trusted certificate with matching IP SAN should connect");
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_wss_rejects_ipv6_literal_with_mismatched_trusted_ip_san() {
    let Some(listener) = bind_ipv6_loopback_or_skip().await else {
        return;
    };
    let port = listener.local_addr().unwrap().port();
    let (acceptor, roots) = ipv6_test_tls("::2");
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        assert!(timeout(TEST_TIMEOUT, acceptor.accept(socket)).await.unwrap().is_err());
    });

    let client = WsClient::builder().root_certificates(roots).build().unwrap();
    let error = match timeout(TEST_TIMEOUT, client.connect(&format!("wss://[::1]:{port}/")))
        .await
        .expect("mismatched IPv6 IP SAN handshake should finish")
    {
        Ok(_) => panic!("a trusted certificate with a mismatched IP SAN must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), WsErrorKind::Tls);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_wss_rejects_an_untrusted_test_ca_as_a_tls_error() {
    let (acceptor, _) = localhost_test_tls();
    let (port, peer) = spawn_test_wss_peer(acceptor).await;
    let error = expect_error(
        timeout(
            TEST_TIMEOUT,
            WsClient::builder()
                .build()
                .unwrap()
                .connect(&format!("wss://localhost:{port}/")),
        )
        .await
        .expect("untrusted TLS handshake should finish with an error"),
    );
    let source = StdError::source(&error);
    let source_variant =
        source
            .and_then(|source| source.downcast_ref::<TungsteniteError>())
            .map(|source| match source {
                TungsteniteError::Tls(_) => "Tls",
                TungsteniteError::Io(_) => "Io",
                TungsteniteError::Http(_) => "Http",
                TungsteniteError::Protocol(_) => "Protocol",
                TungsteniteError::Capacity(_) => "Capacity",
                _ => "Other",
            });
    assert_eq!(
        error.kind(),
        WsErrorKind::Tls,
        "sanitized error={error:?}, source_variant={source_variant:?}"
    );
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_wss_rejects_hostname_mismatch_for_explicitly_trusted_test_ca() {
    let (acceptor, roots) = localhost_test_tls();
    let (port, peer) = spawn_test_wss_peer(acceptor).await;
    let client = WsClient::builder().root_certificates(roots).build().unwrap();
    let error = expect_error(
        timeout(TEST_TIMEOUT, client.connect(&format!("wss://127.0.0.1:{port}/")))
            .await
            .expect("hostname validation should finish with an error"),
    );
    assert_eq!(error.kind(), WsErrorKind::Tls);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[derive(Clone, Copy, Debug)]
enum ResponseCase {
    Status(u16),
    Http10Status(u16),
    Http10Switching,
    MissingUpgrade,
    MissingConnection,
    Connection(&'static str),
    DuplicateConnection(&'static str, &'static str),
    MissingAccept,
    BadAccept,
    DuplicateAcceptSame,
    ConflictingAccept,
    MissingSubprotocol,
    UnproposedSubprotocol,
    DuplicateSubprotocol,
    ObsTextSubprotocol,
    Extension(&'static str),
    DuplicateExtensions,
    ValidNoExtensions,
}

async fn serve_raw_response(case: ResponseCase) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        send_raw_response(socket, case).await.unwrap();
    });
    address
}

async fn send_raw_response(mut socket: TcpStream, case: ResponseCase) -> io::Result<()> {
    let mut request = Vec::new();
    let mut reader = BufReader::new(&mut socket);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "request ended"));
        }
        if line == "\r\n" {
            break;
        }
        request.extend_from_slice(line.as_bytes());
    }
    let key = String::from_utf8(request)
        .unwrap()
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then_some(value.trim().to_owned())
        })
        .unwrap();
    let accept = derive_accept_key(key.as_bytes());
    let response = match case {
        ResponseCase::Status(status) => {
            format!("HTTP/1.1 {status} Test\r\nContent-Length: 0\r\n\r\n")
        }
        ResponseCase::Http10Status(status) => {
            format!("HTTP/1.0 {status} Test\r\nContent-Length: 0\r\n\r\n")
        }
        ResponseCase::Http10Switching => format!(
            "HTTP/1.0 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::MissingUpgrade => format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::MissingConnection => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::Connection(value) => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: {value}\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::DuplicateConnection(first, second) => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: {first}\r\nConnection: {second}\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::MissingAccept => "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n".to_owned(),
        ResponseCase::BadAccept => "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n".to_owned(),
        ResponseCase::DuplicateAcceptSame => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::ConflictingAccept => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Accept: wrong\r\n\r\n"
        ),
        ResponseCase::MissingSubprotocol => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
        ResponseCase::UnproposedSubprotocol => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: other\r\n\r\n"
        ),
        ResponseCase::DuplicateSubprotocol => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: chat\r\nSec-WebSocket-Protocol: chat\r\n\r\n"
        ),
        ResponseCase::ObsTextSubprotocol => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: protocol-secret-marker-{}\r\n\r\n",
            char::from(0x80),
        ),
        ResponseCase::Extension(value) => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: {value}\r\n\r\n"
        ),
        ResponseCase::DuplicateExtensions => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: x-one\r\nSec-WebSocket-Extensions: x-two\r\n\r\n"
        ),
        ResponseCase::ValidNoExtensions => format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        ),
    };
    reader.get_mut().write_all(response.as_bytes()).await
}

#[tokio::test]
async fn test_http_status_details_require_a_valid_http_11_response() {
    let client = WsClient::builder().build().unwrap();
    for use_headers in [false, true] {
        let address = serve_raw_response(ResponseCase::Status(401)).await;
        let result = async {
            if use_headers {
                client.connect_with(&format!("ws://{address}/"), HeaderMap::new()).await
            } else {
                client.connect(&format!("ws://{address}/")).await
            }
        };
        let error = expect_error(
            timeout(TEST_TIMEOUT, result)
                .await
                .expect("HTTP/1.1 rejection finishes"),
        );
        assert_eq!(error.kind(), WsErrorKind::Handshake);
        assert_eq!(error.status_code(), Some(401));
        assert_eq!(error.handshake_failure(), Some(WsHandshakeFailure::Status(401)));

        let address = serve_raw_response(ResponseCase::Http10Status(401)).await;
        let result = async {
            if use_headers {
                client.connect_with(&format!("ws://{address}/"), HeaderMap::new()).await
            } else {
                client.connect(&format!("ws://{address}/")).await
            }
        };
        let error = expect_error(
            timeout(TEST_TIMEOUT, result)
                .await
                .expect("HTTP/1.0 response is rejected"),
        );
        assert_eq!(error.kind(), WsErrorKind::Protocol);
        assert_eq!(error.status_code(), None);
        assert_eq!(error.handshake_failure(), None);

        let address = serve_raw_response(ResponseCase::Http10Switching).await;
        let result = async {
            if use_headers {
                client.connect_with(&format!("ws://{address}/"), HeaderMap::new()).await
            } else {
                client.connect(&format!("ws://{address}/")).await
            }
        };
        let error = expect_error(
            timeout(TEST_TIMEOUT, result)
                .await
                .expect("HTTP/1.0 upgrade is rejected"),
        );
        assert_eq!(error.kind(), WsErrorKind::Protocol);
        assert_eq!(error.status_code(), None);
        assert_eq!(error.handshake_failure(), None);
    }
}

#[tokio::test]
async fn test_rejects_unrequested_extensions_during_handshake() {
    for case in [
        ResponseCase::Extension("x-unknown"),
        ResponseCase::Extension("permessage-deflate"),
        ResponseCase::Extension(""),
        ResponseCase::DuplicateExtensions,
    ] {
        let address = serve_raw_response(case).await;
        let client = WsClient::builder().build().unwrap();
        let error = expect_error(
            timeout(TEST_TIMEOUT, client.connect(&format!("ws://{address}/")))
                .await
                .expect("extension response must complete before deadline"),
        );
        assert_eq!(error.kind(), WsErrorKind::Handshake);
        assert_eq!(error.handshake_failure(), None);
        assert_eq!(error.status_code(), None);
    }
}

#[tokio::test]
async fn test_accepts_handshake_without_extensions() {
    let address = serve_raw_response(ResponseCase::ValidNoExtensions).await;
    let session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .expect("extension-free handshake must finish")
    .expect("extension-free handshake must be accepted");
    assert_eq!(session.response_status_code(), 101);
    assert_eq!(session.selected_subprotocol(), None);
}

#[tokio::test]
async fn test_connection_header_accepts_valid_token_lists() {
    // RFC-valid Connection field values may contain Upgrade among other tokens
    // or across repeated field lines.
    for case in [
        ResponseCase::Connection("keep-alive, Upgrade"),
        ResponseCase::Connection("Upgrade, keep-alive"),
        ResponseCase::Connection("keep-alive, \t uPgRaDe \t"),
        ResponseCase::DuplicateConnection("keep-alive", "Upgrade"),
    ] {
        let address = serve_raw_response(case).await;
        let session = timeout(
            TEST_TIMEOUT,
            WsClient::builder()
                .build()
                .unwrap()
                .connect(&format!("ws://{address}/")),
        )
        .await
        .expect("valid Connection token-list handshake must finish")
        .unwrap_or_else(|error| panic!("valid Connection token list {case:?} was rejected: {error}"));
        assert_eq!(session.response_status_code(), 101, "{case:?}");
        drop(session);
    }
}

#[tokio::test]
async fn test_connection_header_accepts_single_upgrade_token_forms() {
    for case in [
        ResponseCase::Connection("uPgRaDe"),
        // HTTP parsing removes outer optional whitespace around a field value.
        ResponseCase::Connection(" \tUpgrade\t "),
        // tungstenite 0.30.0 reads the first duplicate field with get().
        ResponseCase::DuplicateConnection("Upgrade", "keep-alive"),
    ] {
        let address = serve_raw_response(case).await;
        let session = timeout(
            TEST_TIMEOUT,
            WsClient::builder()
                .build()
                .unwrap()
                .connect(&format!("ws://{address}/")),
        )
        .await
        .expect("single matching field handshake should finish")
        .expect("single case-insensitive Upgrade field should be accepted");
        assert_eq!(session.response_status_code(), 101);
        drop(session);
    }
}

#[tokio::test]
async fn test_connection_header_rejects_invalid_or_missing_upgrade_token() {
    for case in [
        ResponseCase::Connection("x-upgrade"),
        ResponseCase::Connection("upgrader"),
        ResponseCase::Connection("keep-alive"),
        ResponseCase::Connection(""),
        ResponseCase::MissingConnection,
    ] {
        let address = serve_raw_response(case).await;
        let error = expect_error(
            timeout(
                TEST_TIMEOUT,
                WsClient::builder()
                    .build()
                    .unwrap()
                    .connect(&format!("ws://{address}/")),
            )
            .await
            .expect("HTTP handshake response should be parsed before timeout"),
        );
        assert_eq!(error.kind(), WsErrorKind::Handshake);
        assert_eq!(error.handshake_failure(), Some(WsHandshakeFailure::Connection));
    }
}

#[tokio::test]
async fn test_accept_header_requires_exactly_one_matching_value() {
    for case in [
        ResponseCase::MissingAccept,
        ResponseCase::BadAccept,
        ResponseCase::DuplicateAcceptSame,
        ResponseCase::ConflictingAccept,
    ] {
        let address = serve_raw_response(case).await;
        let error = expect_error(
            timeout(
                TEST_TIMEOUT,
                WsClient::builder()
                    .build()
                    .unwrap()
                    .connect(&format!("ws://{address}/")),
            )
            .await
            .expect("invalid Accept response should finish before timeout"),
        );
        assert_eq!(error.kind(), WsErrorKind::Handshake, "case: {case:?}");
        assert_eq!(
            error.handshake_failure(),
            Some(WsHandshakeFailure::Accept),
            "case: {case:?}"
        );
    }

    let address = serve_raw_response(ResponseCase::ValidNoExtensions).await;
    let session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .expect("single matching Accept response should finish")
    .expect("single matching Accept value should be accepted");
    assert_eq!(session.response_status_code(), 101);
}

#[tokio::test]
async fn test_rejects_non_success_and_malformed_handshakes_by_category() {
    let cases = [
        (ResponseCase::Status(401), WsHandshakeFailure::Status(401)),
        (ResponseCase::Status(302), WsHandshakeFailure::Status(302)),
        (ResponseCase::MissingUpgrade, WsHandshakeFailure::Upgrade),
        (ResponseCase::MissingConnection, WsHandshakeFailure::Connection),
        (ResponseCase::BadAccept, WsHandshakeFailure::Accept),
        (ResponseCase::MissingSubprotocol, WsHandshakeFailure::Subprotocol),
        (ResponseCase::UnproposedSubprotocol, WsHandshakeFailure::Subprotocol),
        (ResponseCase::DuplicateSubprotocol, WsHandshakeFailure::Subprotocol),
        (ResponseCase::ObsTextSubprotocol, WsHandshakeFailure::Subprotocol),
    ];
    for (case, expected) in cases {
        let address = serve_raw_response(case).await;
        let client = WsClient::builder()
            .subprotocols(vec!["chat".to_owned()])
            .handshake_timeout(TEST_TIMEOUT)
            .build()
            .unwrap();
        let error = expect_error(
            timeout(TEST_TIMEOUT, client.connect(&format!("ws://{address}/")))
                .await
                .expect("malformed peer should not hang"),
        );
        assert_eq!(error.kind(), WsErrorKind::Handshake, "case: {expected:?}");
        assert_eq!(error.handshake_failure(), Some(expected));
        assert!(!format!("{error:?}").contains("protocol-secret-marker"));
        assert!(!error.to_string().contains("protocol-secret-marker"));
        if let WsHandshakeFailure::Status(status) = expected {
            assert_eq!(error.status_code(), Some(status));
        }
    }
}

#[tokio::test]
async fn test_subprotocol_none_without_offer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        let mut websocket = accept_async(socket).await.unwrap();
        while let Some(message) = timeout(TEST_TIMEOUT, websocket.next()).await.unwrap() {
            if matches!(message.unwrap(), Message::Close(_)) {
                websocket.flush().await.unwrap();
                break;
            }
        }
    });

    let mut session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .expect("handshake should finish")
    .expect("server should accept handshake");
    assert_eq!(session.selected_subprotocol(), None);
    timeout(TEST_TIMEOUT, session.close())
        .await
        .expect("close should be bounded")
        .expect("peer should complete close handshake");
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_sensitive_credentials_are_omitted_from_error_debug_and_display() {
    const SECRET: &str = "Bearer protocol-test-secret";
    let address = serve_raw_response(ResponseCase::Status(401)).await;
    let mut headers = HeaderMap::new();
    headers.insert("authorization", SECRET.parse().unwrap());
    let error = expect_error(
        timeout(
            TEST_TIMEOUT,
            WsClient::builder()
                .headers(headers)
                .handshake_timeout(TEST_TIMEOUT)
                .build()
                .unwrap()
                .connect(&format!("ws://{address}/?access_token=url-secret")),
        )
        .await
        .expect("rejected request should complete"),
    );
    assert_eq!(error.kind(), WsErrorKind::Handshake);
    let diagnostic = format!("{error:?} {error}");
    assert!(!diagnostic.contains(SECRET));
    assert!(!diagnostic.contains("url-secret"));
}

#[tokio::test]
async fn test_disconnect_during_upgrade_is_transport_error_without_leaking_request_secrets() {
    const SECRET: &str = "Bearer upgrade-test-secret";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept())
            .await
            .expect("client should connect")
            .expect("listener should accept client");
        let mut reader = BufReader::new(socket);
        loop {
            let mut line = Vec::new();
            let bytes = timeout(TEST_TIMEOUT, reader.read_until(b'\n', &mut line))
                .await
                .expect("client should send handshake headers")
                .expect("handshake read should succeed");
            assert_ne!(bytes, 0, "client disconnected before completing request");
            if line == b"\r\n" {
                break;
            }
        }
        // Dropping the socket before writing any bytes simulates a peer that
        // accepts the upgrade request and then vanishes without an HTTP reply.
    });
    let mut headers = HeaderMap::new();
    headers.insert("authorization", SECRET.parse().unwrap());
    let error = expect_error(
        timeout(
            TEST_TIMEOUT,
            WsClient::builder()
                .headers(headers)
                .handshake_timeout(TEST_TIMEOUT)
                .build()
                .unwrap()
                .connect(&format!("ws://{address}/?access_token=url-secret")),
        )
        .await
        .expect("disconnect during upgrade should complete"),
    );
    timeout(TEST_TIMEOUT, peer)
        .await
        .expect("peer should finish reading the request")
        .expect("peer task should succeed");

    assert_eq!(error.kind(), WsErrorKind::Transport);
    assert_eq!(error.status_code(), None);
    assert_eq!(error.handshake_failure(), None);
    let diagnostic = format!("{error:?} {error}");
    assert!(!diagnostic.contains(SECRET));
    assert!(!diagnostic.contains("url-secret"));
}

#[tokio::test]
async fn test_tiny_protocol_limits_are_applied_to_real_incoming_messages() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sent, sent_result) = oneshot::channel();
    let peer = spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut websocket = accept_async(socket).await.unwrap();
        let send_result = websocket.send(Message::Binary(vec![0; 9].into())).await;
        let sent_ok = send_result.is_ok();
        let _ = sent.send(sent_ok);
        if sent_ok {
            let _ = timeout(TEST_TIMEOUT, websocket.next()).await;
        }
    });
    let limits = WsSessionLimits {
        max_inbound_frame_bytes: 8,
        max_inbound_message_bytes: 8,
        inbound_bytes: 8,
        outbound_bytes: 8,
        close_timeout: Duration::from_millis(250),
        ..WsSessionLimits::default()
    };
    let mut session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .limits(limits)
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        timeout(TEST_TIMEOUT, sent_result)
            .await
            .expect("peer send should complete")
            .expect("peer send status should be reported")
    );
    let receive_result = timeout(TEST_TIMEOUT, session.receive()).await;
    assert!(
        receive_result.is_ok(),
        "receive timed out; termination snapshot: {:?}",
        session.termination()
    );
    let terminal = receive_result
        .unwrap()
        .expect("protocol error should be delivered once")
        .unwrap_err();
    assert_eq!(terminal.kind(), WsErrorKind::MessageTooLarge);
    assert!(timeout(TEST_TIMEOUT, session.receive()).await.unwrap().is_none());
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}

#[tokio::test]
async fn test_ipv6_literal_connects_when_loopback_is_available() {
    let Some(listener) = bind_ipv6_loopback_or_skip().await else {
        return;
    };
    let address = listener.local_addr().unwrap();
    let peer = spawn(async move {
        let (socket, _) = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap().unwrap();
        let mut websocket = accept_async(socket).await.unwrap();
        let message = timeout(TEST_TIMEOUT, websocket.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(message.into_text().unwrap(), "ipv6");
        websocket.send(Message::Text("connected".into())).await.unwrap();
        while let Some(Ok(message)) = websocket.next().await {
            if matches!(message, Message::Close(_)) {
                break;
            }
        }
    });
    let mut session = timeout(
        TEST_TIMEOUT,
        WsClient::builder()
            .build()
            .unwrap()
            .connect(&format!("ws://{address}/")),
    )
    .await
    .expect("IPv6 handshake deadline")
    .expect("IPv6 literal should connect");
    session.send(WsMessage::Text("ipv6".into())).await.unwrap();
    assert!(matches!(
        timeout(TEST_TIMEOUT, session.receive()).await.unwrap(),
        Some(Ok(WsMessage::Text(text))) if text == "connected"
    ));
    drop(session);
    timeout(TEST_TIMEOUT, peer).await.unwrap().unwrap();
}
