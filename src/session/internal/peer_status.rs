// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use super::session_failure::SessionFailure;

/// Reader lifecycle state observed by the writer and session driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PeerStatus {
    /// The reader is still polling the peer.
    Open,
    /// The peer sent a Close frame, with its raw code when present.
    Closed(
        /// Raw peer Close status code, or `None` when no code was sent.
        Option<u16>,
    ),
    /// The reader exited with a classified failure.
    Failed(
        /// Classified reader failure retained for the terminal result.
        SessionFailure,
    ),
}
