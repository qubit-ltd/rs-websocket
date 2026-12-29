// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::error::Error;
use std::fmt;

use crate::error::WsConfigFailure;
use crate::error::WsErrorKind;
use crate::error::WsHandshakeFailure;

/// A transport or protocol error with safe formatting and structured context.
///
/// Accessors expose the category, structured handshake or configuration
/// context, and the safe kind of a directly classified runtime I/O failure.
/// The latter never retains or exposes the original runtime error text.
/// `Display` and `Debug` omit both the retained source and the runtime I/O
/// kind. Runtime session failures do not retain an error source; explicitly
/// supplied sources, such as those passed to [`WsError::with_source`], remain
/// available through [`Error::source`].
///
/// # Examples
///
/// ```
/// use std::error::Error as _;
/// use std::io;
/// use qubit_websocket::{WsError, WsErrorKind};
///
/// let error = WsError::with_source(WsErrorKind::Transport, io::Error::other("reset"));
/// assert_eq!(error.kind(), WsErrorKind::Transport);
/// assert!(error.source().is_some());
/// assert!(!error.to_string().contains("reset"));
/// ```
#[must_use]
pub struct WsError {
    /// Stable, non-sensitive classification of the operation failure.
    kind: WsErrorKind,
    /// HTTP status recorded from a complete valid HTTP/1.1 rejection
    /// response. Other failures and HTTP/1.0 responses leave this unrecorded.
    status_code: Option<u16>,
    /// Structured reason for a recognized opening-handshake failure. A
    /// status rejection is recorded only after valid HTTP/1.1 response parsing.
    handshake_failure: Option<WsHandshakeFailure>,
    /// Structured, value-free reason for a numeric configuration failure.
    config_failure: Option<WsConfigFailure>,
    /// Safe category of a direct runtime I/O failure, when available.
    io_error_kind: Option<std::io::ErrorKind>,
    /// Optional diagnostic cause, deliberately omitted by `Debug` and
    /// `Display`.
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl WsError {
    /// Creates an error without a source.
    ///
    /// # Parameters
    ///
    /// * `kind` — stable category for the failure.
    ///
    /// # Returns
    ///
    /// An error with no retained diagnostic cause or handshake context.
    #[inline]
    pub fn new(kind: WsErrorKind) -> Self {
        Self {
            kind,
            status_code: None,
            handshake_failure: None,
            config_failure: None,
            io_error_kind: None,
            source: None,
        }
    }

    /// Creates an error retaining an underlying source for explicit diagnosis.
    ///
    /// The source must be thread-safe and `'static`; its text is not included
    /// in this error's `Debug` or `Display` output. It remains available
    /// through [`Error::source`].
    ///
    /// # Type Parameters
    ///
    /// * `E` — concrete error type retained as the diagnostic cause.
    ///
    /// # Parameters
    ///
    /// * `kind` — stable category for the failure.
    /// * `source` — thread-safe, `'static` diagnostic cause.
    ///
    /// # Returns
    ///
    /// An error retaining `source` for explicit source traversal.
    pub fn with_source<E>(kind: WsErrorKind, source: E) -> Self
    where
        E: Error + Send + Sync + 'static,
    {
        Self {
            kind,
            status_code: None,
            handshake_failure: None,
            config_failure: None,
            io_error_kind: None,
            source: Some(Box::new(source)),
        }
    }

    /// Creates an error with a safe runtime I/O category and no retained text.
    ///
    /// # Parameters
    ///
    /// - `kind`: Stable category for the failure.
    /// - `io_error_kind`: Safe runtime I/O category, if the failure came from
    ///   direct socket I/O.
    pub(crate) fn with_io_error_kind(kind: WsErrorKind, io_error_kind: Option<std::io::ErrorKind>) -> Self {
        let mut error = Self::new(kind);
        error.io_error_kind = io_error_kind;
        error
    }

    /// Creates an `InvalidConfig` error with a safe structured reason.
    ///
    /// # Parameters
    ///
    /// * `failure` — value-free reason for the rejected numeric configuration.
    ///
    /// # Returns
    ///
    /// An `InvalidConfig` error that exposes `failure` through its accessor.
    pub(crate) fn invalid_config(failure: WsConfigFailure) -> Self {
        let mut error = Self::new(WsErrorKind::InvalidConfig);
        error.config_failure = Some(failure);
        error
    }

    /// Returns the stable error category.
    ///
    /// # Returns
    ///
    /// The category supplied when this error was created.
    #[inline]
    pub fn kind(&self) -> WsErrorKind {
        self.kind
    }
    /// Returns the safe kind of a directly classified runtime I/O error.
    ///
    /// `Some(kind)` is present only when the selected failure came directly
    /// from runtime socket I/O after connection setup. This includes a direct
    /// `TimedOut` I/O error, even though its [`WsErrorKind`] is `Timeout`.
    /// `None` is used for protocol and other non-I/O failures, manually
    /// constructed errors, and operation or Tokio deadline expirations. It
    /// does not prove that no I/O fault occurred; this value is not inferred
    /// from [`Error::source`]. The original I/O error text is not retained,
    /// and `Display` and `Debug` do not include this kind.
    #[inline]
    pub const fn io_error_kind(&self) -> Option<std::io::ErrorKind> {
        self.io_error_kind
    }
    /// Returns the numeric HTTP status recorded from a complete valid
    /// HTTP/1.1 rejection response.
    ///
    /// `None` means no HTTP status was recorded. For example, parse/version
    /// failures (including HTTP/1.0 401), ordinary network I/O, or a manually
    /// constructed error have no recorded status; complete valid HTTP/1.1 401
    /// returns `Some(401)`.
    ///
    /// # Returns
    ///
    /// `Some(status)` contains the status from a complete valid HTTP/1.1
    /// rejection response. `None` means the field was not recorded, including
    /// parse/version failures, ordinary network I/O, and manual construction.
    #[inline]
    pub fn status_code(&self) -> Option<u16> {
        self.status_code
    }
    /// Returns the structured handshake failure, if applicable.
    ///
    /// `None` means no recognized handshake-specific reason was recorded.
    /// HTTP/1.1 401 records `Some(Status(401))`; structured upgrade validation
    /// can record a reason without a status, while parse/version failures and
    /// ordinary network I/O record neither.
    ///
    /// # Returns
    ///
    /// `Some(failure)` contains the recognized reason; `None` means no
    /// handshake-specific reason was recorded. HTTP/1.1 401 records
    /// `Some(Status(401))`; HTTP/1.0 401 and ordinary network I/O record
    /// `None`.
    #[inline]
    pub fn handshake_failure(&self) -> Option<WsHandshakeFailure> {
        self.handshake_failure
    }
    /// Returns the structured numeric configuration failure, if recorded.
    ///
    /// `None` does not imply valid configuration: manually created errors and
    /// configuration failures outside numeric option validation may have no
    /// structured detail.
    ///
    /// # Returns
    ///
    /// The safe validation reason, or `None` when no such reason was recorded.
    #[inline]
    pub const fn config_failure(&self) -> Option<WsConfigFailure> {
        self.config_failure
    }
    /// Adds a numeric HTTP status to this error.
    ///
    /// # Parameters
    ///
    /// * `status_code` — HTTP status supplied by the peer.
    ///
    /// # Returns
    ///
    /// This error with the supplied status code attached.
    #[inline]
    pub fn with_status_code(mut self, status_code: u16) -> Self {
        self.status_code = Some(status_code);
        self
    }
    /// Adds a structured handshake failure to this error.
    ///
    /// # Parameters
    ///
    /// * `failure` — recognized reason for the opening-handshake failure.
    ///
    /// # Returns
    ///
    /// This error with the supplied handshake failure attached.
    #[inline]
    pub fn with_handshake_failure(mut self, failure: WsHandshakeFailure) -> Self {
        self.handshake_failure = Some(failure);
        self
    }
}

impl fmt::Display for WsError {
    /// Formats only the stable category and structured handshake context.
    ///
    /// # Parameters
    ///
    /// - `f`: Formatter receiving the error text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WebSocket {:?}", self.kind)?;
        if let Some(status) = self.status_code {
            write!(f, " (status {status})")?;
        }
        if let Some(failure) = self.handshake_failure {
            write!(f, ": {failure:?}")?;
        }
        if let Some(failure) = self.config_failure {
            write!(f, ": {failure:?} ({})", failure.field())?;
        }
        Ok(())
    }
}

impl fmt::Debug for WsError {
    /// Formats safe error context without including the underlying source.
    ///
    /// # Parameters
    ///
    /// - `f`: Formatter receiving the safe error representation.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("WsError");
        debug
            .field("kind", &self.kind)
            .field("status_code", &self.status_code)
            .field("handshake_failure", &self.handshake_failure);
        if let Some(failure) = self.config_failure {
            debug
                .field("config_failure", &failure)
                .field("config_field", &failure.field());
        }
        debug.finish_non_exhaustive()
    }
}

impl Error for WsError {
    /// Exposes the retained diagnostic cause only to explicit source traversal.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|source| source as &(dyn Error + 'static))
    }
}
