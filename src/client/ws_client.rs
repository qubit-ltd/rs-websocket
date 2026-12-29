// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::sync::Arc;

use http::HeaderMap;

use crate::client::internal::TlsConfigCache;
use crate::client::internal::connect_socket;
use crate::error::WsError;
use crate::options::WsClientOptions;
use crate::session::WsSession;

/// An immutable WebSocket client configuration snapshot.
///
/// Build clients through [`WsClient::builder`] so timeouts, session budgets,
/// request headers, and protocol tokens are validated before a connection is
/// opened. `ws` endpoints use TCP directly without initializing TLS. Secure
/// connections lazily build and reuse TLS configuration for this client;
/// clones share both their immutable validated options and that configuration
/// cache, while independently built clients keep their trust policies and TLS
/// session resumption state separate.
/// `wss` endpoints use an already installed rustls provider, or use a
/// per-client aws-lc fallback until a default provider is installed. WSS always
/// verifies the peer certificate chain and hostname, including when custom
/// trust roots are configured. Applications that require ring or a custom
/// provider should install it with `CryptoProvider::install_default` before
/// the first WSS connection.
///
/// # Examples
///
/// ```
/// use qubit_websocket::WsClient;
///
/// # async fn example() -> Result<(), qubit_websocket::WsError> {
/// let client = WsClient::builder().build()?;
/// let _session = client.connect("wss://events.example.com/ws").await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct WsClient {
    /// Validated, immutable configuration used for each connection.
    pub(crate) options: Arc<WsClientOptions>,
    /// Lazily built TLS configuration shared by this client and its clones.
    pub(crate) tls_config_cache: Arc<TlsConfigCache>,
}

impl WsClient {
    /// Starts building a WebSocket client.
    ///
    /// # Returns
    ///
    /// Returns a builder initialized with the client's default options.
    #[inline]
    #[must_use]
    pub fn builder() -> super::WsClientBuilder {
        super::WsClientBuilder {
            options: WsClientOptions::default(),
        }
    }
}

impl WsClient {
    /// Opens a WebSocket using the client's default request headers.
    ///
    /// The URL must be an absolute `ws` or `wss` URL with a valid host and
    /// port. TCP connection and opening-handshake deadlines use the configured
    /// timeouts. For WSS, TLS configuration waiting and construction, TLS
    /// negotiation, and HTTP upgrade share the handshake timeout. Configuration
    /// construction runs on a blocking worker and may finish after timeout or
    /// cancellation; it never owns the TCP socket. Runtime scheduling means
    /// the configured timeout sum is not a strict wall-clock bound for the
    /// whole call. Errors distinguish invalid
    /// URLs/configuration, transport, TLS, handshake, protocol, and timeout
    /// failures. A complete valid HTTP/1.1 401 response is a `Handshake`
    /// error with `Some(401)` and `Some(WsHandshakeFailure::Status(401))`;
    /// structured upgrade validation failures can be `Handshake` without a
    /// status. HTTP response-format failures can be `Handshake` without
    /// details. HTTP version failures, including HTTP/1.0 401, are
    /// `Protocol` with no recorded status or handshake failure. Ordinary
    /// network I/O during upgrade is `Transport`. See
    /// [`WsError::status_code`] and [`WsError::handshake_failure`]. When no
    /// rustls provider is installed, WSS uses the client's cached aws-lc
    /// fallback. A provider installed later is used
    /// by the next WSS connection; an installed provider that cannot
    /// negotiate a safe protocol version produces `InvalidConfig`.
    /// The calling Tokio runtime must have both I/O and time drivers enabled.
    /// A runtime without either driver can panic when this method performs
    /// socket I/O or starts a deadline.
    ///
    /// # Parameters
    ///
    /// - `url`: Absolute `ws` or `wss` URL identifying the endpoint.
    ///
    /// # Returns
    ///
    /// Returns the established session after the opening handshake succeeds.
    ///
    /// # Errors
    ///
    /// Returns a [`WsError`] when the URL or client configuration is invalid,
    /// including when configured headers exceed the HTTP header map capacity,
    /// or when DNS, TCP, TLS, the handshake, the protocol, or a timeout fails.
    ///
    /// # Panics
    ///
    /// Panics if the current Tokio runtime is missing its I/O or time driver.
    pub async fn connect(&self, url: &str) -> Result<WsSession, WsError> {
        self.connect_with(url, HeaderMap::new()).await
    }

    /// Opens a WebSocket with per-connection request headers.
    ///
    /// Per-connection values replace default values of the same header name;
    /// headers owned by the WebSocket handshake are rejected as
    /// `InvalidConfig`. The combined header map is capacity checked before TCP
    /// connection, and a capacity error is reported as `InvalidConfig`. The URL
    /// and connection errors have the same conditions as [`WsClient::connect`].
    /// The calling Tokio runtime must have both I/O and time drivers enabled.
    /// A runtime without either driver can panic when this method performs
    /// socket I/O or starts a deadline.
    ///
    /// # Parameters
    ///
    /// - `url`: Absolute `ws` or `wss` URL identifying the endpoint.
    /// - `headers`: Request headers that override defaults with matching names.
    ///
    /// # Returns
    ///
    /// Returns the established session after the opening handshake succeeds.
    ///
    /// # Errors
    ///
    /// Returns a [`WsError`] when the URL or client configuration is invalid,
    /// caller headers include handshake-owned fields, the combined header map
    /// exceeds its capacity, or a connection stage fails as described by
    /// [`WsClient::connect`], including an incompatible installed rustls
    /// provider for WSS. HTTP response classification and recorded status
    /// details follow the same rules as [`WsClient::connect`].
    ///
    /// # Panics
    ///
    /// Panics if the current Tokio runtime is missing its I/O or time driver.
    pub async fn connect_with(&self, url: &str, headers: HeaderMap) -> Result<WsSession, WsError> {
        let connected = connect_socket(url, &self.options, &self.tls_config_cache, &headers).await?;
        Ok(WsSession::from_connected(connected, self.options.limits.clone()))
    }
}
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use http::HeaderMap;
    use http::HeaderValue;

    use super::WsClient;

    fn custom_roots() -> rustls::RootCertStore {
        let certificate = rcgen::generate_simple_self_signed(["localhost".to_owned()])
            .expect("generate custom trust-root certificate");
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(certificate.cert.der().clone())
            .expect("add custom trust-root certificate");
        roots
    }

    fn client_with_custom_options(roots: rustls::RootCertStore) -> WsClient {
        let mut headers = HeaderMap::new();
        headers.insert("x-client-test", HeaderValue::from_static("configured"));

        WsClient::builder()
            .headers(headers)
            .subprotocols(vec!["chat.v1".to_owned(), "events.v1".to_owned()])
            .root_certificates(roots)
            .build()
            .expect("build client with custom options")
    }

    #[test]
    fn test_client_clones_share_options() {
        let client = client_with_custom_options(custom_roots());
        let clone = client.clone();

        assert!(Arc::ptr_eq(&client.options, &clone.options));
        assert_eq!(clone.options.headers["x-client-test"], "configured");
        assert_eq!(clone.options.subprotocols, ["chat.v1", "events.v1"]);
        assert!(matches!(
            &clone.options.trust_roots,
            crate::options::WsTrustRoots::Additional(roots) if roots.roots.len() == 1
        ));
    }

    #[test]
    fn test_independent_clients_do_not_share_options() {
        let roots = custom_roots();
        let first_client = client_with_custom_options(roots.clone());
        let second_client = client_with_custom_options(roots);

        assert!(!Arc::ptr_eq(&first_client.options, &second_client.options));
        assert_eq!(first_client.options.headers, second_client.options.headers);
        assert_eq!(first_client.options.subprotocols, second_client.options.subprotocols);
        assert!(matches!(
            &first_client.options.trust_roots,
            crate::options::WsTrustRoots::Additional(roots) if roots.roots.len() == 1
        ));
        assert!(matches!(
            &second_client.options.trust_roots,
            crate::options::WsTrustRoots::Additional(roots) if roots.roots.len() == 1
        ));
    }

    #[tokio::test]
    async fn test_client_clones_share_tls_configuration() {
        let client = WsClient::builder().build().expect("build client");
        let clone = client.clone();

        let first = client.tls_config_cache.get().await.expect("build client TLS config");
        let second = clone
            .tls_config_cache
            .get()
            .await
            .expect("reuse cloned client TLS config");

        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn test_independent_clients_isolate_tls_trust_policy() {
        let first_client = WsClient::builder()
            .exclusive_root_certificates(rustls::RootCertStore::empty())
            .build()
            .expect("build first client");
        let second_client = WsClient::builder().build().expect("build second client");

        let first = first_client
            .tls_config_cache
            .get()
            .await
            .expect("build exclusive-trust TLS config");
        let second = second_client
            .tls_config_cache
            .get()
            .await
            .expect("build default-trust TLS config");

        assert!(!Arc::ptr_eq(&first, &second));
    }
}
