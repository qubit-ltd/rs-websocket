// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::sync::Arc;

use tokio::sync::Notify;

use super::super::bounded_queue::BoundedQueue;
use super::super::driver_context::DriverContext;
use super::super::terminal_state::TerminalState;
use crate::error::WsErrorKind;

/// Guard that closes outbound admission and publishes the driver's terminal
/// state.
///
/// Dropping an active guard records an internal failure, covering cancellation
/// before the driver future reaches its normal completion path.
pub(super) struct DriverCompletion {
    /// Outbound queue closed when the driver finishes or is cancelled.
    outbound: BoundedQueue,
    /// Shared terminal snapshot that preserves the first published result.
    terminal: Arc<std::sync::Mutex<Option<TerminalState>>>,
    /// Notifier awakened when this guard publishes the first terminal result.
    terminal_changed: Arc<Notify>,
    /// Whether dropping this guard still needs to publish an internal failure.
    active: bool,
}

impl DriverCompletion {
    /// Creates a guard with the session's shared completion state.
    ///
    /// The guard must exist before the driver future is polled so dropping an
    /// unpolled future also closes outbound admission and publishes failure.
    ///
    /// # Parameters
    ///
    /// - `context`: Session queues and terminal-state notification handles.
    pub(super) fn new(context: &DriverContext) -> Self {
        Self {
            outbound: context.outbound.clone(),
            terminal: context.terminal.clone(),
            terminal_changed: context.terminal_changed.clone(),
            active: true,
        }
    }

    /// Publishes normal driver completion and disables the cancellation
    /// fallback.
    ///
    /// # Parameters
    ///
    /// - `termination`: Combined reader and writer outcome for the session.
    pub(super) fn complete(mut self, termination: TerminalState) {
        self.publish(termination);
        self.active = false;
    }

    /// Closes outbound admission and publishes only if no terminal state won.
    ///
    /// # Parameters
    ///
    /// - `termination`: Terminal result proposed by normal completion or drop.
    fn publish(&self, termination: TerminalState) {
        self.outbound.close();
        let mut state = self.terminal.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let published = if state.is_none() {
            *state = Some(termination);
            true
        } else {
            false
        };
        drop(state);
        if published {
            self.terminal_changed.notify_waiters();
        }
    }
}

impl Drop for DriverCompletion {
    /// Publishes an internal failure when the driver future is dropped early.
    fn drop(&mut self) {
        if self.active {
            self.publish(TerminalState::error(WsErrorKind::Internal));
        }
    }
}
