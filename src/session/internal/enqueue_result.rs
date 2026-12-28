// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use super::session_failure::SessionFailure;

/// Result of waiting to enqueue one inbound message while servicing controls.
///
/// The reader retains at most the message currently waiting for queue capacity.
/// It continues polling control frames during that wait; additional application
/// data or expiry of the no-progress deadline takes the slow-consumer path.
#[must_use]
#[derive(Debug)]
pub(super) enum EnqueueResult {
    /// The waiting message was admitted to the bounded inbound queue.
    Queued,
    /// The inbound queue closed before it could admit the message.
    Closed,
    /// A local close request stopped the wait.
    LocalClose,
    /// The peer sent Close while the reader was waiting for capacity.
    PeerClosed(
        /// Raw peer Close status code, or `None` when the frame has no code.
        Option<u16>,
    ),
    /// More application data arrived while the retained message awaited
    /// capacity.
    Overflow,
    /// The no-progress deadline expired while the retained message awaited
    /// capacity.
    Stalled,
    /// Reading failed; the category distinguishes transport, protocol, and
    /// capacity failures.
    Error(
        /// Classified cause of the read failure.
        SessionFailure,
    ),
    /// A malformed peer Close failed and the backend queued a `1002` reply.
    ProtocolError,
}
