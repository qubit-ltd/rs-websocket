// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::net::Ipv6Addr;
use std::sync::Arc;

use http::HeaderMap;
use http::HeaderValue;
use http::Request;
use http::Uri;
use http::header::HeaderName;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::Connector;
use tokio_tungstenite::client_async_tls_with_config;
use tokio_tungstenite::tungstenite::Error as TungsteniteError;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use super::ConnectedSocket;
use super::TlsConfigCache;
use crate::error::WsError;
use crate::error::WsErrorKind;
use crate::error::WsHandshakeFailure;
use crate::options::WsClientOptions;

/// Opens a WebSocket connection with separate TCP and opening-handshake
/// deadlines.
///
/// The TCP connect is bounded by `connect_timeout`; for WSS, TLS configuration
/// waiting and construction, TLS negotiation, and HTTP upgrade share
/// `handshake_timeout`. Each call builds a
/// fresh request from the configured defaults and the headers supplied for this
/// connection. A WSS connection obtains a cached TLS configuration tied to the
/// active provider identity; the cache is scoped to the client and shared by
/// its clones. Timeout failures use `Timeout`, TCP failures use `Transport`,
/// ordinary I/O failures during TLS or HTTP upgrade use `Transport`, TLS
/// failures use `Tls`, and HTTP status or known upgrade-validation failures use
/// `Handshake`; other WebSocket protocol failures use `Protocol`. Plain `ws`
/// connections do not construct TLS configuration. For `wss`, an installed
/// rustls provider is used; when none is installed, the connection uses an
/// aws-lc provider without changing the process default. Configuration
/// construction runs on a blocking worker and does not block the async
/// executor. Submitted work may finish after timeout or cancellation, but it
/// retains only the cache and never the TCP socket. Runtime scheduling means
/// the configured timeout sum is not a strict wall-clock bound.
///
/// # Parameters
///
/// - `url`: Absolute WebSocket endpoint to connect to.
/// - `options`: Connection, timeout, header, and TLS configuration.
/// - `tls_config_cache`: Client-scoped TLS configuration and session cache.
/// - `headers`: Per-connection headers applied after configured defaults.
///
/// # Returns
///
/// The established socket and selected subprotocol, or a categorized error for
/// the failed connection stage.
///
/// # Errors
///
/// Returns `InvalidConfig` for invalid options or headers, `InvalidUrl` for an
/// invalid endpoint, `Timeout` when either deadline expires, and the documented
/// transport, TLS, handshake, or protocol category for connection failures.
/// It also returns `InvalidConfig` when the selected rustls provider cannot
/// support a safe protocol version for WSS.
pub(crate) async fn connect_socket(
    url: &str,
    options: &WsClientOptions,
    tls_config_cache: &Arc<TlsConfigCache>,
    headers: &HeaderMap,
) -> Result<ConnectedSocket, WsError> {
    options.validate()?;
    super::super::ws_client_builder::validate_subprotocols(&options.subprotocols)?;
    let uri = parse_websocket_uri(url)?;
    let authority = uri.authority().ok_or_else(invalid_url)?;
    let host = normalize_tcp_host(authority.host())?;
    if host.is_empty() || authority.as_str().contains('@') {
        return Err(invalid_url());
    }
    let port = websocket_port(&uri)?;

    let uses_tls = uri.scheme_str() == Some("wss");
    let request = build_request(uri, options, headers)?;

    let tcp = timeout(options.connect_timeout, TcpStream::connect((host, port)))
        .await
        .map_err(|_| WsError::new(WsErrorKind::Timeout))?
        .map_err(|error| WsError::with_source(WsErrorKind::Transport, error))?;

    let mut config = WebSocketConfig::default();
    config.max_frame_size = Some(options.limits.max_inbound_frame_bytes);
    config.max_message_size = Some(options.limits.max_inbound_message_bytes);
    config.write_buffer_size = 0;
    config.max_write_buffer_size = WsClientOptions::checked_write_buffer_limit(options.limits.outbound_bytes)
        .ok_or_else(|| WsError::new(WsErrorKind::InvalidConfig))?;

    let (stream, response) = timeout(options.handshake_timeout, async {
        let connector = if uses_tls {
            Some(Connector::Rustls(tls_config_cache.get().await?))
        } else {
            Some(Connector::Plain)
        };
        client_async_tls_with_config(request, tcp, Some(config), connector)
            .await
            .map_err(map_handshake_error)
    })
    .await
    .map_err(|_| WsError::new(WsErrorKind::Timeout))??;

    let status_code = response.status().as_u16();
    validate_response_extensions(response.headers())?;
    let selected_subprotocol = selected_subprotocol(response.headers(), &options.subprotocols)?;
    Ok(ConnectedSocket {
        stream,
        selected_subprotocol,
        status_code,
    })
}

/// Removes URL brackets from an IPv6 literal before creating the TCP target.
/// DNS names and IPv4 literals are passed through unchanged.
///
/// # Parameters
///
/// - `host`: Host text obtained from the URI authority.
///
/// # Returns
///
/// TCP-compatible host text, or `InvalidUrl` for malformed IPv6 brackets.
///
/// # Errors
///
/// Returns `InvalidUrl` when bracketed host text is not a valid IPv6 literal.
fn normalize_tcp_host(host: &str) -> Result<String, WsError> {
    if host.contains('[') || host.contains(']') {
        let literal = host
            .strip_prefix('[')
            .and_then(|value| value.strip_suffix(']'))
            .ok_or_else(invalid_url)?;
        let address = literal.parse::<Ipv6Addr>().map_err(|_| invalid_url())?;
        return Ok(address.to_string());
    }
    Ok(host.to_owned())
}

/// Extracts an explicit authority port and validates its decimal `u16` form.
///
/// # Parameters
///
/// - `authority`: Authority text from a parsed URI.
///
/// # Returns
///
/// The explicit port, or `None` when the authority omits a port.
///
/// # Errors
///
/// Returns `InvalidUrl` when an explicit port is empty, non-decimal, or out of
/// range.
fn explicit_authority_port(authority: &str) -> Result<Option<u16>, WsError> {
    let port = if authority.starts_with('[') {
        let closing_bracket = authority.find(']').ok_or_else(invalid_url)?;
        let suffix = &authority[closing_bracket + 1..];
        if suffix.is_empty() {
            return Ok(None);
        }
        suffix.strip_prefix(':').ok_or_else(invalid_url)?
    } else {
        let Some((_, port)) = authority.rsplit_once(':') else {
            return Ok(None);
        };
        port
    };
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_url());
    }
    port.parse::<u16>().map(Some).map_err(|_| invalid_url())
}

/// Selects an explicit or scheme-default TCP port for a validated URI.
///
/// # Parameters
///
/// - `uri`: Validated WebSocket endpoint whose authority and scheme select the
///   port.
///
/// # Returns
///
/// The explicit authority port or the default port for `ws` or `wss`.
///
/// # Errors
///
/// Returns `InvalidUrl` when the URI has no authority, an invalid explicit
/// port, or an unsupported scheme.
fn websocket_port(uri: &Uri) -> Result<u16, WsError> {
    let authority = uri.authority().ok_or_else(invalid_url)?;
    match explicit_authority_port(authority.as_str())? {
        Some(port) => Ok(port),
        None => match uri.scheme_str() {
            Some("ws") => Ok(80),
            Some("wss") => Ok(443),
            _ => Err(invalid_url()),
        },
    }
}

/// Builds a new opening request from the endpoint and header configuration.
///
/// The request starts with tungstenite's standard WebSocket headers, then
/// configured default headers are applied, followed by per-connection headers;
/// a per-connection value therefore replaces all default values with the same
/// name. Both user header sets are validated before applying either set, and
/// capacity errors return `InvalidConfig` before a TCP connection is opened.
///
/// # Parameters
///
/// - `uri`: Validated endpoint used to create the protocol request.
/// - `options`: Default headers and offered subprotocols.
/// - `headers`: Per-connection headers that override configured defaults.
///
/// # Returns
///
/// A request ready for the opening handshake, or `InvalidConfig` if user
/// headers or subprotocols are invalid.
///
/// # Errors
///
/// Returns `InvalidConfig` when a header or subprotocol is invalid.
fn build_request(uri: Uri, options: &WsClientOptions, headers: &HeaderMap) -> Result<Request<()>, WsError> {
    validate_request_headers(&options.headers)?;
    validate_request_headers(headers)?;

    let mut request = uri.into_client_request().map_err(|_| invalid_url())?;
    let target = request.headers_mut();
    append_header_values(target, &options.headers, headers)?;
    append_header_values(target, headers, &HeaderMap::new())?;
    if !options.subprotocols.is_empty() {
        let value = HeaderValue::from_str(&options.subprotocols.join(", "))
            .map_err(|_| WsError::new(WsErrorKind::InvalidConfig))?;
        target
            .try_insert(HeaderName::from_static("sec-websocket-protocol"), value)
            .map_err(|_| WsError::new(WsErrorKind::InvalidConfig))?;
    }
    Ok(request)
}

/// Validates caller headers without changing the request.
///
/// # Parameters
///
/// - `headers`: Caller-provided names checked against handshake-owned headers.
fn validate_request_headers(headers: &HeaderMap) -> Result<(), WsError> {
    if headers.keys().any(|name| {
        name == "host" || name == "connection" || name == "upgrade" || name.as_str().starts_with("sec-websocket-")
    }) {
        return Err(WsError::new(WsErrorKind::InvalidConfig));
    }
    Ok(())
}

/// Adds all values from a previously validated header set using fallible APIs.
///
/// # Parameters
///
/// - `target`: Request headers that receive the accepted values.
/// - `headers`: Validated header values to append.
/// - `replaced_names`: Header names that must keep their existing values.
fn append_header_values(
    target: &mut HeaderMap,
    headers: &HeaderMap,
    replaced_names: &HeaderMap,
) -> Result<(), WsError> {
    for name in headers.keys() {
        if replaced_names.contains_key(name) {
            continue;
        }
        for value in headers.get_all(name) {
            target
                .try_append(name.clone(), value.clone())
                .map_err(|_| WsError::new(WsErrorKind::InvalidConfig))?;
        }
    }
    Ok(())
}

/// Parses and validates an endpoint accepted by the WebSocket client.
///
/// Only absolute `ws` and `wss` URIs with a non-empty host are accepted. User
/// information, fragments, malformed ports, and ports outside the `u16` range
/// are rejected as `InvalidUrl`.
///
/// # Parameters
///
/// - `url`: Endpoint text to parse and validate.
///
/// # Returns
///
/// The parsed WebSocket URI, or `InvalidUrl` when an endpoint constraint fails.
///
/// # Errors
///
/// Returns `InvalidUrl` when the endpoint is not an absolute valid `ws` or
/// `wss` URI accepted by the client.
fn parse_websocket_uri(url: &str) -> Result<Uri, WsError> {
    if url.contains('#') {
        return Err(invalid_url());
    }
    let uri: Uri = url.parse().map_err(|_| invalid_url())?;
    if !matches!(uri.scheme_str(), Some("ws" | "wss")) {
        return Err(invalid_url());
    }
    let authority = uri.authority().ok_or_else(invalid_url)?;
    if authority.as_str().contains('@') || authority.host().is_empty() {
        return Err(invalid_url());
    }
    let authority_text = authority.as_str();
    if authority_text.contains('[') || authority_text.contains(']') {
        if !authority_text.starts_with('[') {
            return Err(invalid_url());
        }
        let closing_bracket = authority_text.find(']').ok_or_else(invalid_url)?;
        let literal = &authority_text[1..closing_bracket];
        let suffix = &authority_text[closing_bracket + 1..];
        if literal.contains('[') || suffix.contains('[') || suffix.contains(']') {
            return Err(invalid_url());
        }
        literal.parse::<Ipv6Addr>().map_err(|_| invalid_url())?;
    }
    if authority.port().is_none() && !authority.as_str().starts_with('[') && authority.as_str().contains(':') {
        return Err(invalid_url());
    }
    explicit_authority_port(authority_text)?;
    Ok(uri)
}

/// Validates and returns the single subprotocol selected by the peer.
///
/// This helper runs only after tungstenite has validated the opening handshake.
/// Tungstenite rejects an omitted selection when the request offered
/// subprotocols; this helper relies on that check rather than repeating it.
/// In the successful connection path, `None` therefore means no subprotocol
/// was offered or selected. Keep the public handshake regression tests when
/// replacing the backend or reusing this helper.
///
/// `None` means the response omitted the selection. A present value must
/// contain exactly one valid value that was offered by the client; duplicate
/// header fields, comma-separated values, malformed text, or an unoffered value
/// produce a structured `Handshake` error.
///
/// # Parameters
///
/// - `headers`: Response headers received from the peer.
/// - `offered`: Subprotocols sent in the opening request.
///
/// # Returns
///
/// The selected offered subprotocol, `None` when omitted, or a structured
/// `Handshake` error for an invalid selection.
///
/// # Errors
///
/// Returns `Handshake` when the peer selects malformed, duplicate, or
/// unoffered subprotocol text.
fn selected_subprotocol(headers: &HeaderMap, offered: &[String]) -> Result<Option<String>, WsError> {
    let values = headers.get_all("sec-websocket-protocol");
    let mut values = values.iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(handshake_failure(WsHandshakeFailure::Subprotocol));
    }
    let value = value
        .to_str()
        .map_err(|_| handshake_failure(WsHandshakeFailure::Subprotocol))?;
    let selected = value.trim();
    if selected.is_empty() || selected.contains(',') || !offered.iter().any(|protocol| protocol == selected) {
        return Err(handshake_failure(WsHandshakeFailure::Subprotocol));
    }
    Ok(Some(selected.to_owned()))
}

/// Rejects response extensions because this client never proposes extensions.
///
/// The check is based only on whether the response contains the extension
/// header. It does not copy or inspect the peer-provided value.
///
/// # Parameters
///
/// - `headers`: Response headers received from the peer.
///
/// # Returns
///
/// Returns `Ok(())` when the response omits the extension header.
///
/// # Errors
///
/// Returns a sanitized `Handshake` error when the extension header is present,
/// including when it is empty or repeated. The error carries no response
/// status, handshake failure detail, source, or peer-provided value.
fn validate_response_extensions(headers: &HeaderMap) -> Result<(), WsError> {
    if headers.contains_key("sec-websocket-extensions") {
        return Err(WsError::new(WsErrorKind::Handshake));
    }
    Ok(())
}

/// Maps tungstenite opening failures into stable, safe WebSocket error classes.
///
/// HTTP status and known handshake failures are retained as structured values;
/// relevant underlying errors remain available only through `Error::source()`
/// for explicit diagnosis. `WsError`'s `Display` and `Debug` omit that source,
/// so formatting the mapped error does not expose transport or TLS details.
///
/// # Parameters
///
/// - `error`: The error returned by tungstenite during the opening handshake.
///
/// # Returns
///
/// A categorized `WsError` that preserves structured handshake details.
fn map_handshake_error(error: TungsteniteError) -> WsError {
    match error {
        TungsteniteError::Http(response) => {
            let status = response.status().as_u16();
            WsError::new(WsErrorKind::Handshake)
                .with_status_code(status)
                .with_handshake_failure(WsHandshakeFailure::Status(status))
        }
        TungsteniteError::Tls(source) => WsError::with_source(WsErrorKind::Tls, source),
        TungsteniteError::Io(source) if io_error_contains_rustls_error(&source) => {
            WsError::with_source(WsErrorKind::Tls, source)
        }
        TungsteniteError::Url(_) => invalid_url(),
        TungsteniteError::Protocol(ProtocolError::MissingUpgradeWebSocketHeader) => {
            handshake_failure(WsHandshakeFailure::Upgrade)
        }
        TungsteniteError::Protocol(ProtocolError::MissingConnectionUpgradeHeader) => {
            handshake_failure(WsHandshakeFailure::Connection)
        }
        TungsteniteError::Protocol(ProtocolError::SecWebSocketAcceptKeyMismatch) => {
            handshake_failure(WsHandshakeFailure::Accept)
        }
        TungsteniteError::Protocol(ProtocolError::SecWebSocketSubProtocolError(_)) => {
            handshake_failure(WsHandshakeFailure::Subprotocol)
        }
        source @ TungsteniteError::Protocol(ProtocolError::HandshakeIncomplete) => {
            WsError::with_source(WsErrorKind::Transport, source)
        }
        source @ TungsteniteError::Protocol(_) => WsError::with_source(WsErrorKind::Protocol, source),
        TungsteniteError::Io(source) => WsError::with_source(WsErrorKind::Transport, source),
        source @ (TungsteniteError::ConnectionClosed | TungsteniteError::AlreadyClosed) => {
            WsError::with_source(WsErrorKind::Transport, source)
        }
        source @ (TungsteniteError::Capacity(_)
        | TungsteniteError::WriteBufferFull(_)
        | TungsteniteError::Utf8(_)
        | TungsteniteError::HttpFormat(_)) => WsError::with_source(WsErrorKind::Handshake, source),
        source @ TungsteniteError::AttackAttempt => WsError::with_source(WsErrorKind::Protocol, source),
    }
}

/// Reports whether an I/O error's source chain contains a rustls error.
///
/// This allows TLS failures wrapped by the transport layer to retain the `Tls`
/// category. It inspects types only and does not format or expose source text.
///
/// # Parameters
///
/// - `error`: I/O error whose source chain may contain a rustls error.
///
/// # Returns
///
/// `true` when the source chain contains a `rustls::Error`.
fn io_error_contains_rustls_error(error: &std::io::Error) -> bool {
    let mut source = error
        .get_ref()
        .map(|source| source as &(dyn std::error::Error + 'static));
    while let Some(error) = source {
        if error.downcast_ref::<rustls::Error>().is_some() {
            return true;
        }
        source = error.source();
    }
    false
}

/// Creates the source-free error used for rejected or malformed endpoint URLs.
///
/// # Returns
///
/// An `InvalidUrl` error without an underlying source.
fn invalid_url() -> WsError {
    WsError::new(WsErrorKind::InvalidUrl)
}

/// Creates a structured opening-handshake error without retaining peer text.
///
/// Only the stable failure category is exposed; response headers and other
/// peer-controlled details are not copied into the error's formatted output.
///
/// # Parameters
///
/// - `failure`: Stable handshake failure category to retain.
///
/// # Returns
///
/// A `Handshake` error containing that category without peer-controlled text.
fn handshake_failure(failure: WsHandshakeFailure) -> WsError {
    WsError::new(WsErrorKind::Handshake).with_handshake_failure(failure)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    use http::HeaderMap;
    use http::HeaderValue;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::Error as TungsteniteError;
    use tokio_tungstenite::tungstenite::error::CapacityError;
    use tokio_tungstenite::tungstenite::error::ProtocolError;
    use tokio_tungstenite::tungstenite::error::SubProtocolError;
    use tokio_tungstenite::tungstenite::error::TlsError;
    use tokio_tungstenite::tungstenite::error::UrlError;

    use super::build_request;
    use super::connect_socket;
    use super::explicit_authority_port;
    use super::map_handshake_error;
    use super::normalize_tcp_host;
    use super::parse_websocket_uri;
    use super::selected_subprotocol;
    use super::validate_response_extensions;
    use super::websocket_port;
    use crate::client::internal::TlsConfigCache;
    use crate::error::WsErrorKind;
    use crate::error::WsHandshakeFailure;
    use crate::options::WsClientOptions;
    use crate::options::WsTrustRoots;

    #[test]
    fn test_explicit_authority_port_accepts_decimal_u16_boundaries() {
        assert_eq!(explicit_authority_port("example.com:0").unwrap(), Some(0));
        assert_eq!(explicit_authority_port("127.0.0.1:65535").unwrap(), Some(65535));
        assert_eq!(explicit_authority_port("[::1]:80").unwrap(), Some(80));
        assert_eq!(explicit_authority_port("example.com").unwrap(), None);
        assert_eq!(explicit_authority_port("[::1]").unwrap(), None);
    }

    #[test]
    fn test_explicit_authority_port_rejects_invalid_decimal_text() {
        for authority in [
            "example.com:+80",
            "example.com:",
            "example.com:65536",
            "127.0.0.1:+80",
            "[::1]:+80",
            "[::1]:",
            "[::1]:65536",
        ] {
            assert!(explicit_authority_port(authority).is_err(), "authority: {authority}");
        }
    }

    #[tokio::test]
    async fn test_tls_config_wait_is_in_handshake_timeout_and_releases_tcp_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
        let address = listener.local_addr().expect("test listener address");
        let peer = tokio::spawn(async move {
            let (mut socket, _) = timeout(Duration::from_secs(2), listener.accept())
                .await
                .expect("peer accepts TCP before test deadline")
                .expect("peer accepts connection");
            let mut byte = [0_u8; 1];
            let count = timeout(Duration::from_secs(2), socket.read(&mut byte))
                .await
                .expect("cancelled connect releases TCP socket")
                .expect("read socket close");
            assert_eq!(count, 0, "client socket reaches EOF after handshake timeout");
        });
        let cache = Arc::new(TlsConfigCache::new(WsTrustRoots::Default));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        cache.set_build_hook(move || {
            entered_tx.send(()).expect("notify config build entered");
            release_rx
                .recv_timeout(Duration::from_secs(3))
                .expect("watchdog releases paused config build");
        });
        let options = crate::options::WsClientOptions {
            handshake_timeout: Duration::from_millis(100),
            ..crate::options::WsClientOptions::default()
        };
        let url = format!("wss://{address}/");
        let connect = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { connect_socket(&url, &options, &cache, &HeaderMap::new()).await }
        });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(2)))
            .await
            .expect("entered waiter task")
            .expect("config build entered");

        let result = timeout(Duration::from_secs(2), connect)
            .await
            .expect("connect returns by external test deadline")
            .expect("connect task completes");
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("paused configuration exceeds handshake deadline"),
        };
        assert_eq!(error.kind(), WsErrorKind::Timeout);
        peer.await.expect("peer observes released socket");
        let _ = release_tx.send(());
        timeout(Duration::from_secs(2), cache.get())
            .await
            .expect("background build releases cache gate")
            .expect("TLS config builds after release");
    }

    #[test]
    fn test_websocket_uri_validation_preserves_path_and_query() {
        let uri = parse_websocket_uri("wss://example.test/socket?room=one").unwrap();
        assert_eq!(uri.path_and_query().unwrap().as_str(), "/socket?room=one");
        for url in [
            "http://example.test/",
            "https://example.test/",
            "ws://user:secret@example.test/",
            "ws://example.test/#fragment",
            "ws:///missing-host",
            "ws://example.test:invalid/",
            "ws://[::1]suffix/",
            "ws://[[::1]]/",
            "ws://::1]/",
        ] {
            assert_eq!(parse_websocket_uri(url).unwrap_err().kind(), WsErrorKind::InvalidUrl);
        }
    }

    #[test]
    fn test_websocket_port_selects_scheme_defaults_and_explicit_boundaries() {
        for (url, expected) in [
            ("ws://example.test/", 80),
            ("wss://example.test/", 443),
            ("ws://example.test:0/", 0),
            ("wss://[::1]:65535/", 65535),
        ] {
            let uri = parse_websocket_uri(url).unwrap();
            assert_eq!(websocket_port(&uri).unwrap(), expected, "url: {url}");
        }
    }

    #[test]
    fn test_websocket_uri_rejects_invalid_ipv6_ports() {
        for scheme in ["ws", "wss"] {
            for port in ["", "invalid", "65536", "+80", "80:90"] {
                let url = format!("{scheme}://[::1]:{port}/socket?room=one");
                assert_eq!(
                    parse_websocket_uri(&url).unwrap_err().kind(),
                    WsErrorKind::InvalidUrl,
                    "url: {url}"
                );
            }
            let url = format!("{scheme}://[::1]/socket?room=one");
            let uri = parse_websocket_uri(&url).unwrap();
            assert_eq!(uri.port_u16(), None);
            for port in [0_u16, 80, 443, 65535] {
                let url = format!("{scheme}://[::1]:{port}/socket?room=one");
                let uri = parse_websocket_uri(&url).unwrap();
                assert_eq!(uri.port_u16(), Some(port));
                assert_eq!(uri.path_and_query().unwrap().as_str(), "/socket?room=one");
            }
        }
    }

    #[test]
    fn test_tcp_host_normalization_handles_ipv6_dns_and_ipv4() {
        assert_eq!(normalize_tcp_host("[::1]").unwrap(), "::1");
        assert_eq!(normalize_tcp_host("example.test").unwrap(), "example.test");
        assert_eq!(normalize_tcp_host("127.0.0.1").unwrap(), "127.0.0.1");
        for host in ["[not-ipv6]", "[::1", "::1]", "[fe80::1%eth0]"] {
            assert_eq!(normalize_tcp_host(host).unwrap_err().kind(), WsErrorKind::InvalidUrl);
        }
    }

    #[test]
    fn test_tungstenite_handshake_failures_keep_their_specific_category() {
        let cases = [
            (
                ProtocolError::MissingUpgradeWebSocketHeader,
                WsHandshakeFailure::Upgrade,
            ),
            (
                ProtocolError::MissingConnectionUpgradeHeader,
                WsHandshakeFailure::Connection,
            ),
            (ProtocolError::SecWebSocketAcceptKeyMismatch, WsHandshakeFailure::Accept),
        ];
        for (cause, expected) in cases {
            let error = map_handshake_error(TungsteniteError::Protocol(cause));
            assert_eq!(error.kind(), WsErrorKind::Handshake);
            assert_eq!(error.handshake_failure(), Some(expected));
        }

        let error = map_handshake_error(TungsteniteError::Protocol(ProtocolError::SecWebSocketSubProtocolError(
            SubProtocolError::InvalidSubProtocol,
        )));
        assert_eq!(error.kind(), WsErrorKind::Handshake);
        assert_eq!(error.handshake_failure(), Some(WsHandshakeFailure::Subprotocol));
    }

    #[test]
    fn test_selected_subprotocol_accepts_only_one_offered_value() {
        let offered = vec!["chat".to_owned(), "events".to_owned()];
        let mut headers = HeaderMap::new();
        assert_eq!(selected_subprotocol(&headers, &offered).unwrap(), None);

        headers.insert("sec-websocket-protocol", HeaderValue::from_static(" chat "));
        assert_eq!(
            selected_subprotocol(&headers, &offered).unwrap(),
            Some("chat".to_owned())
        );

        for value in ["", "chat, events", "other"] {
            headers.insert("sec-websocket-protocol", HeaderValue::from_str(value).unwrap());
            let error = selected_subprotocol(&headers, &offered).unwrap_err();
            assert_eq!(error.kind(), WsErrorKind::Handshake);
            assert_eq!(error.handshake_failure(), Some(WsHandshakeFailure::Subprotocol));
        }

        headers.append("sec-websocket-protocol", HeaderValue::from_static("events"));
        assert_eq!(
            selected_subprotocol(&headers, &offered)
                .unwrap_err()
                .handshake_failure(),
            Some(WsHandshakeFailure::Subprotocol)
        );

        headers.clear();
        headers.insert(
            "sec-websocket-protocol",
            HeaderValue::from_bytes(&[0xff]).expect("opaque header bytes are accepted by HTTP"),
        );
        assert_eq!(
            selected_subprotocol(&headers, &offered)
                .unwrap_err()
                .handshake_failure(),
            Some(WsHandshakeFailure::Subprotocol)
        );
    }

    #[test]
    fn test_response_extension_header_is_rejected_even_when_empty() {
        let headers = HeaderMap::new();
        assert!(validate_response_extensions(&headers).is_ok());

        let mut headers = HeaderMap::new();
        headers.insert("sec-websocket-extensions", HeaderValue::from_static(""));
        let error = validate_response_extensions(&headers).unwrap_err();
        assert_eq!(error.kind(), WsErrorKind::Handshake);
        assert_eq!(error.handshake_failure(), None);
    }

    #[test]
    fn test_request_building_applies_default_headers_and_connection_overrides() {
        let mut options = WsClientOptions::default();
        options.headers.insert("x-mode", HeaderValue::from_static("default"));
        options.headers.insert("x-keep", HeaderValue::from_static("kept"));
        options.subprotocols = vec!["chat".to_owned(), "events".to_owned()];

        let mut per_connection = HeaderMap::new();
        per_connection.insert("x-mode", HeaderValue::from_static("connection"));
        let request = build_request(
            parse_websocket_uri("ws://example.test/socket").unwrap(),
            &options,
            &per_connection,
        )
        .unwrap();

        assert_eq!(request.headers()["x-mode"], "connection");
        assert_eq!(request.headers()["x-keep"], "kept");
        assert_eq!(request.headers()["sec-websocket-protocol"], "chat, events");

        let mut reserved = HeaderMap::new();
        reserved.insert("connection", HeaderValue::from_static("close"));
        assert_eq!(
            build_request(
                parse_websocket_uri("ws://example.test/socket").unwrap(),
                &options,
                &reserved,
            )
            .unwrap_err()
            .kind(),
            WsErrorKind::InvalidConfig
        );
    }

    #[test]
    fn test_ordinary_io_error_is_not_misclassified_as_tls() {
        let source = std::io::Error::other("connection reset");
        let error = map_handshake_error(TungsteniteError::Io(source));

        assert_eq!(error.kind(), WsErrorKind::Transport);
    }

    #[test]
    fn test_handshake_error_mapping_keeps_transport_and_protocol_categories() {
        let errors = [
            (
                TungsteniteError::Protocol(ProtocolError::HandshakeIncomplete),
                WsErrorKind::Transport,
            ),
            (TungsteniteError::ConnectionClosed, WsErrorKind::Transport),
            (TungsteniteError::AlreadyClosed, WsErrorKind::Transport),
            (
                TungsteniteError::Url(UrlError::UnsupportedUrlScheme),
                WsErrorKind::InvalidUrl,
            ),
            (TungsteniteError::Tls(TlsError::InvalidDnsName), WsErrorKind::Tls),
            (
                TungsteniteError::Capacity(CapacityError::MessageTooLong { size: 9, max_size: 8 }),
                WsErrorKind::Handshake,
            ),
            (TungsteniteError::AttackAttempt, WsErrorKind::Protocol),
        ];

        for (source, expected) in errors {
            assert_eq!(map_handshake_error(source).kind(), expected);
        }
    }
}
