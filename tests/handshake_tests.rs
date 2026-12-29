// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use http::HeaderMap;
use qubit_websocket::WsClient;
use qubit_websocket::WsErrorKind;

#[test]
fn test_builder_rejects_invalid_subprotocol_tokens() {
    for subprotocols in [
        vec!["chat".to_owned(), "chat".to_owned()],
        vec!["chat,superchat".to_owned()],
        vec!["chat protocol".to_owned()],
        vec!["chat\nprotocol".to_owned()],
    ] {
        let error = match WsClient::builder().subprotocols(subprotocols).build() {
            Ok(_) => panic!("invalid subprotocol tokens must be rejected"),
            Err(error) => error,
        };

        assert_eq!(
            error.kind(),
            WsErrorKind::InvalidConfig,
            "invalid subprotocol tokens must produce an invalid configuration error"
        );
    }
}

#[tokio::test]
async fn test_connect_rejects_reserved_connection_headers_before_connecting() {
    let client = WsClient::builder().build().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap());

    let error = match client.connect_with("ws://127.0.0.1:1/", headers).await {
        Ok(_) => panic!("reserved connection header must be rejected"),
        Err(error) => error,
    };

    assert_eq!(error.kind(), WsErrorKind::InvalidConfig);
}

#[tokio::test]
async fn test_connect_rejects_malformed_ipv6_authorities_as_invalid_url() {
    let client = WsClient::builder().build().unwrap();
    for url in ["ws://[not-ipv6]/", "ws://[::1", "ws://[::1]suffix/"] {
        let error = match client.connect(url).await {
            Ok(_) => panic!("malformed IPv6 authority must be rejected: {url}"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), WsErrorKind::InvalidUrl, "url: {url}");
    }
}

#[tokio::test]
async fn test_connect_rejects_invalid_ipv6_ports() {
    let client = WsClient::builder().build().unwrap();
    for scheme in ["ws", "wss"] {
        for port in ["", "invalid", "65536", "+80", "80:90"] {
            let url = format!("{scheme}://[::1]:{port}/");
            let result = tokio::time::timeout(std::time::Duration::from_secs(2), client.connect(&url))
                .await
                .expect("invalid URL rejection must finish promptly");
            let error = match result {
                Ok(_) => panic!("invalid IPv6 port connected: {url}"),
                Err(error) => error,
            };
            assert_eq!(error.kind(), WsErrorKind::InvalidUrl, "url: {url}");
        }
    }
}

#[tokio::test]
async fn test_connect_rejects_invalid_explicit_ports_for_dns_ipv4_and_ipv6() {
    let client = WsClient::builder().build().unwrap();
    for url in [
        "ws://example.test:+80/",
        "wss://example.test:/",
        "ws://127.0.0.1:+80/",
        "ws://127.0.0.1:65536/",
        "ws://[::1]:+80/",
        "wss://[::1]:/",
        "ws://[::1]:65536/",
    ] {
        let error = match client.connect(url).await {
            Ok(_) => panic!("invalid explicit port must be rejected: {url}"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), WsErrorKind::InvalidUrl, "url: {url}");
    }
}
