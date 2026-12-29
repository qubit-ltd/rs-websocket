// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::io;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use http::HeaderMap;
use qubit_websocket::WsClient;
use qubit_websocket::WsErrorKind;
use qubit_websocket::WsHandshakeFailure;
use rcgen::generate_simple_self_signed;
use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::net::TcpListener as TokioTcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

enum PeerResponse {
    Success,
    Unauthorized,
}

fn read_request(socket: &mut TcpStream) -> io::Result<String> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut request = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "request read deadline"));
        }
        socket.set_read_timeout(Some(remaining))?;
        let count = socket.read(&mut chunk)?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "peer closed before request headers",
            ));
        }
        request.extend_from_slice(&chunk[..count]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8(request).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

struct HttpPeer {
    finished: Receiver<()>,
    worker: thread::JoinHandle<()>,
    socket: Arc<Mutex<Option<TcpStream>>>,
}

impl HttpPeer {
    fn join(self) {
        match self.finished.recv_timeout(Duration::from_secs(5)) {
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.worker.join().expect("HTTP peer task exits");
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(socket) = self.socket.lock().expect("peer socket lock").take() {
                    let _ = socket.shutdown(Shutdown::Both);
                }
                let result = self.worker.join();
                panic!("HTTP peer did not finish before deadline: {result:?}");
            }
        }
    }
}

fn spawn_http_peer(response: PeerResponse) -> (SocketAddr, HttpPeer) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let socket = Arc::new(Mutex::new(None));
    let peer_socket = Arc::clone(&socket);
    let (finished, completion) = mpsc::channel();
    let peer = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(3);
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(connection) => break connection,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "HTTP peer accept deadline");
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept WebSocket client: {error}"),
            }
        };
        *peer_socket.lock().expect("peer socket lock") = Some(stream.try_clone().unwrap());
        stream.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
        let request = read_request(&mut stream).expect("read WebSocket handshake request");
        if matches!(response, PeerResponse::Success) {
            let request = request.to_ascii_lowercase();
            assert!(request.starts_with("get /chat?room=one http/1.1\r\n"));
            assert!(request.contains("authorization: bearer once\r\n"));
            assert!(request.contains("x-trace: trace-default\r\n"));
        }
        let response = match response {
            PeerResponse::Unauthorized => "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n".to_owned(),
            PeerResponse::Success => {
                let key = request
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("sec-websocket-key").then_some(value.trim())
                    })
                    .unwrap();
                let accept = derive_accept_key(key.as_bytes());
                format!(
                    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: chat\r\n\r\n"
                )
            }
        };
        stream.write_all(response.as_bytes()).unwrap();
        let _ = finished.send(());
    });
    (
        address,
        HttpPeer {
            finished: completion,
            worker: peer,
            socket,
        },
    )
}

#[test]
fn test_read_request_reports_unexpected_eof() {
    if let Ok(address) = std::env::var("WS_READ_REQUEST_EOF_PROBE") {
        let mut socket = TcpStream::connect(address).expect("connect EOF probe peer");
        let error = read_request(&mut socket).expect_err("EOF before headers must fail");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        return;
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind EOF probe");
    listener.set_nonblocking(true).expect("nonblocking probe listener");
    let address = listener.local_addr().expect("probe address");
    let mut child = Command::new(std::env::current_exe().expect("test executable"))
        .arg("--exact")
        .arg("test_read_request_reports_unexpected_eof")
        .arg("--nocapture")
        .env("WS_READ_REQUEST_EOF_PROBE", address.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start EOF probe child");
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut accepted = false;
    while Instant::now() < deadline {
        match listener.accept() {
            Ok((socket, _)) => {
                drop(socket);
                accepted = true;
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(10)),
            Err(error) => panic!("accept EOF probe client: {error}"),
        }
    }
    assert!(accepted, "EOF probe child did not connect before deadline");
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("poll EOF probe child") {
            assert!(status.success(), "EOF probe child failed: {status}");
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    child.kill().expect("kill stuck EOF probe child");
    child.wait().expect("reap stuck EOF probe child");
    panic!("read_request did not return after peer EOF");
}

#[tokio::test]
async fn test_public_client_completes_handshake_and_overlays_headers() {
    let (address, peer) = spawn_http_peer(PeerResponse::Success);
    let mut defaults = HeaderMap::new();
    defaults.insert("authorization", "Bearer default".parse().unwrap());
    defaults.insert("x-trace", "trace-default".parse().unwrap());
    let client = WsClient::builder()
        .headers(defaults)
        .subprotocols(vec!["chat".to_owned()])
        .build()
        .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Bearer once".parse().unwrap());
    let session = client
        .connect_with(&format!("ws://{address}/chat?room=one"), headers)
        .await
        .unwrap();
    assert_eq!(session.response_status_code(), 101);
    assert_eq!(session.selected_subprotocol(), Some("chat"));
    peer.join();
}

#[tokio::test]
async fn test_public_client_rejects_invalid_explicit_ports_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind signed-port probe");
    listener
        .set_nonblocking(true)
        .expect("set signed-port probe nonblocking");
    let port = listener.local_addr().expect("signed-port probe address").port();
    let client = WsClient::builder().build().unwrap();
    for url in [
        format!("ws://127.0.0.1:+{port}/"),
        "ws://127.0.0.1:/".to_owned(),
        "ws://127.0.0.1:65536/".to_owned(),
        "ws://example.test:+80/".to_owned(),
        "ws://[::1]:+80/".to_owned(),
        "wss://[::1]:/".to_owned(),
    ] {
        let error = match client.connect_with(&url, HeaderMap::new()).await {
            Ok(_) => panic!("invalid explicit port must be rejected: {url}"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), WsErrorKind::InvalidUrl, "url: {url}");
    }
    assert!(
        matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock),
        "signed port validation must not open a TCP connection"
    );
}

#[tokio::test]
async fn test_public_client_connects_to_ipv6_loopback_when_available() {
    let listener = match TokioTcpListener::bind("[::1]:0").await {
        Ok(listener) => listener,
        Err(_) => return,
    };
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let _websocket = tokio_tungstenite::accept_async(tcp).await.unwrap();
    });
    let client = WsClient::builder().build().unwrap();
    let session = client
        .connect(&format!("ws://[::1]:{}/", address.port()))
        .await
        .unwrap();
    assert_eq!(session.response_status_code(), 101);
    server.await.unwrap();
}

#[tokio::test]
async fn test_public_client_classifies_peer_handshake_status() {
    let (address, peer) = spawn_http_peer(PeerResponse::Unauthorized);
    let client = WsClient::builder().build().unwrap();
    let error = match client.connect(&format!("ws://{address}/")).await {
        Ok(_) => panic!("unauthorized response must fail the opening handshake"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), WsErrorKind::Handshake);
    assert_eq!(error.status_code(), Some(401));
    assert_eq!(error.handshake_failure(), Some(WsHandshakeFailure::Status(401)));
    peer.join();
}

#[tokio::test]
async fn test_public_client_connects_with_an_explicit_local_trust_root() {
    let generated = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = CertificateDer::from(generated.cert.der().to_vec());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(generated.key_pair.serialize_der()));
    let mut roots = RootCertStore::empty();
    roots.add(certificate.clone()).unwrap();
    let server_config = ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("supported server protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        let _websocket = tokio_tungstenite::accept_async(tls).await.unwrap();
    });
    let client = WsClient::builder().exclusive_root_certificates(roots).build().unwrap();
    let session = client
        .connect(&format!("wss://localhost:{}/", address.port()))
        .await
        .unwrap();
    assert_eq!(session.response_status_code(), 101);
    server.await.unwrap();
}

#[tokio::test]
async fn test_public_client_classifies_an_untrusted_certificate_as_tls() {
    let generated = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate = CertificateDer::from(generated.cert.der().to_vec());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(generated.key_pair.serialize_der()));
    let server_config = ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("supported server protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        acceptor.accept(tcp).await
    });
    let client = WsClient::builder().build().unwrap();
    let error = match client.connect(&format!("wss://localhost:{}/", address.port())).await {
        Ok(_) => panic!("untrusted certificate must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), WsErrorKind::Tls);
    assert!(server.await.unwrap().is_err());
}
