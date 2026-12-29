// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

/// A specific reason why a WebSocket opening handshake failed. `Status` is
/// recorded only for a complete valid HTTP/1.1 non-101 response; parse/version
/// failures and HTTP/1.0 responses do not produce this reason. Other variants
/// identify structured upgrade validation failures and need not have a status.
/// HTTP response-format parser errors may also be classified as `Handshake`
/// without a recorded status or structured failure.
///
/// # Examples
///
/// ```
/// use qubit_websocket::WsHandshakeFailure;
///
/// let failure = WsHandshakeFailure::Status(401);
/// assert_eq!(failure, WsHandshakeFailure::Status(401));
/// ```
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WsHandshakeFailure {
    /// The peer returned this non-switching status in a complete valid
    /// HTTP/1.1 response, retained as its code.
    Status(
        /// HTTP status code returned by the peer.
        u16,
    ),
    /// The response omitted or changed the required `Upgrade: websocket`
    /// header.
    Upgrade,
    /// The response omitted or changed the required `Connection: Upgrade`
    /// header.
    Connection,
    /// The response supplied an invalid `Sec-WebSocket-Accept` value.
    Accept,
    /// The response selected an unoffered, duplicated, or invalid subprotocol.
    Subprotocol,
}
