// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::fmt;

use rustls::RootCertStore;

/// Selects the trusted certificate authorities used for secure WebSocket
/// connections.
///
/// `Default` trusts the standard WebPKI roots, `Additional` combines those
/// roots with caller-supplied authorities, and `Exclusive` trusts only the
/// supplied authorities. Certificate and hostname checks remain enabled.
///
/// # Examples
///
/// ```
/// use qubit_websocket::WsTrustRoots;
///
/// let roots = WsTrustRoots::Default;
/// assert!(matches!(roots, WsTrustRoots::Default));
/// ```
#[derive(Clone)]
pub enum WsTrustRoots {
    /// Use the standard WebPKI server roots bundled with `webpki-roots`.
    Default,
    /// Use the standard WebPKI roots plus the supplied roots; duplicate roots
    /// do not disable certificate or hostname verification.
    Additional(
        /// Extra authorities added to the standard WebPKI roots.
        RootCertStore,
    ),
    /// Use only the supplied roots; certificate and hostname verification
    /// remain enabled, so the store must contain a root trusted for the URL
    /// host.
    Exclusive(
        /// Authorities trusted in place of the standard WebPKI roots.
        RootCertStore,
    ),
}

impl fmt::Debug for WsTrustRoots {
    /// Formats the selected mode and root count without certificate contents.
    ///
    /// # Parameters
    ///
    /// - `f`: Formatter receiving the mode and root-count representation.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("Default"),
            Self::Additional(roots) => f.debug_struct("Additional").field("root_count", &roots.len()).finish(),
            Self::Exclusive(roots) => f.debug_struct("Exclusive").field("root_count", &roots.len()).finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use rustls::RootCertStore;

    use super::WsTrustRoots;

    #[test]
    fn test_debug_format_reports_trust_mode_and_root_count_without_certificate_data() {
        assert_eq!(format!("{:?}", WsTrustRoots::Default), "Default");
        assert_eq!(
            format!("{:?}", WsTrustRoots::Additional(RootCertStore::empty())),
            "Additional { root_count: 0 }"
        );
        assert_eq!(
            format!("{:?}", WsTrustRoots::Exclusive(RootCertStore::empty())),
            "Exclusive { root_count: 0 }"
        );
    }
}
