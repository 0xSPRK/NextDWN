//! Error types produced by the download engine.

use std::path::PathBuf;
use thiserror::Error;

/// Failures reported by the engine.
#[derive(Debug, Error)]
pub enum Error {
    /// An HTTP transport or protocol error.
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// A filesystem operation failed.
    #[error("I/O error on {path:?}: {source}")]
    Io {
        /// Path involved in the failure.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: std::io::Error,
    },

    /// The server answered with an unexpected status code.
    #[error("unexpected HTTP status {status}")]
    Status {
        /// HTTP status code.
        status: u16,
        /// Optional `Retry-After` value in seconds.
        retry_after: Option<u64>,
    },

    /// A `Content-Range` header could not be parsed or did not match the request.
    #[error("invalid Content-Range: {0}")]
    InvalidContentRange(String),

    /// The target file already exists and must not be overwritten.
    #[error("target file already exists: {0:?}")]
    TargetExists(PathBuf),

    /// Fewer bytes were stored than the server announced.
    #[error("incomplete download: expected {expected} bytes, got {actual}")]
    Incomplete {
        /// Expected number of bytes.
        expected: u64,
        /// Number of bytes actually stored.
        actual: u64,
    },

    /// The writer task terminated unexpectedly.
    #[error("part writer failed: {0}")]
    Writer(String),

    /// The download was cancelled by the caller.
    #[error("download cancelled")]
    Cancelled,

    /// The event receiver was dropped.
    #[error("progress channel closed")]
    EventChannelClosed,

    /// All retry attempts were exhausted.
    #[error("retries exhausted after {attempts} attempts: {reason}")]
    RetriesExhausted {
        /// Number of attempts made.
        attempts: u32,
        /// Last failure reason.
        reason: String,
    },

    /// The URL could not be parsed.
    #[error("invalid URL: {0}")]
    InvalidUrl(String),

    /// A caller-provided header was malformed.
    #[error("invalid header {name:?}: {reason}")]
    InvalidHeader {
        /// Header name.
        name: String,
        /// Reason it was rejected.
        reason: String,
    },

    /// A request, response header, or body chunk timed out.
    #[error("request timed out")]
    Timeout,

    /// The server ignored a resume range and sent the full resource; restart from zero.
    #[error("server ignored resume range; restarting from zero")]
    RestartRequired,
}

impl Error {
    /// Returns whether the failure is likely transient and can be retried.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Http(_)
            | Self::Incomplete { .. }
            | Self::Timeout
            | Self::RestartRequired
            | Self::Status {
                status: 429 | 503, ..
            } => true,
            Self::Status { .. }
            | Self::Io { .. }
            | Self::InvalidContentRange(_)
            | Self::TargetExists(_)
            | Self::Writer(_)
            | Self::Cancelled
            | Self::EventChannelClosed
            | Self::RetriesExhausted { .. }
            | Self::InvalidUrl(_)
            | Self::InvalidHeader { .. } => false,
        }
    }

    /// Returns the `Retry-After` delay, if the server provided one.
    #[must_use]
    pub const fn retry_after(&self) -> Option<u64> {
        match self {
            Self::Status {
                retry_after: Some(secs),
                ..
            } => Some(*secs),
            _ => None,
        }
    }
}
