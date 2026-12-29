// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

/// Stable, non-sensitive category for a WebSocket operation failure.
///
/// `Transport` covers DNS/TCP connection establishment and ordinary network
/// I/O while the HTTP upgrade is in progress or after it completes. TLS
/// negotiation failures retain their own categories. A complete valid
/// HTTP/1.1 non-101 response (such as 401) is `Handshake`; HTTP response-format
/// failures can be `Handshake` without details. HTTP version failures
/// (including HTTP/1.0 401) are `Protocol`, ordinary network I/O during
/// upgrade is `Transport`, and structured upgrade validation failures can be
/// `Handshake` without a status. A driver task join failure is `Internal`;
/// formatting a [`WsError`](crate::WsError) does not reveal its retained
/// source.
///
/// # Examples
///
/// ```
/// use qubit_websocket::WsErrorKind;
///
/// let kind = WsErrorKind::Transport;
/// assert_eq!(kind, WsErrorKind::Transport);
/// ```
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WsErrorKind {
    /// Client options violate a required limit or protocol constraint.
    InvalidConfig,
    /// The URL is not a valid `ws` or `wss` endpoint.
    InvalidUrl,
    /// DNS/TCP connection setup or ordinary WebSocket transport I/O failed.
    Transport,
    /// TLS negotiation or certificate verification failed.
    Tls,
    /// A complete valid HTTP/1.1 rejection, HTTP response-format error, or
    /// structured WebSocket upgrade validation failed. Not every HTTP
    /// rejection reaches this category: HTTP version failures are `Protocol`,
    /// and ordinary network I/O is `Transport`.
    Handshake,
    /// HTTP version validation failed, or a WebSocket connection violated the
    /// protocol, including invalid UTF-8 in a text message or Close reason.
    Protocol,
    /// An inbound frame exceeded the configured frame size when frame and
    /// message limits differ. With equal limits, capacity errors are reported
    /// as [`MessageTooLarge`](Self::MessageTooLarge) because the source limit
    /// cannot be distinguished.
    FrameTooLarge,
    /// An inbound message exceeded its configured size. When frame and message
    /// limits are equal, this category also covers an oversized individual
    /// frame because the source limit cannot be distinguished.
    MessageTooLarge,
    /// An inbound session error raised when additional application data arrives
    /// while a message is waiting for admission and queue capacity has not yet
    /// returned.
    InboundBackpressure,
    /// An operation exceeded its configured deadline.
    Timeout,
    /// The session driver encountered an unexpected lifecycle state or its
    /// task panicked or was cancelled.
    Internal,
}
