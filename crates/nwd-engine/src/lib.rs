//! HTTP downloading, segmented transfers, and disk writes.

#![forbid(unsafe_code)]

pub mod cancel;
pub mod engine;
pub mod error;
pub mod probe;
pub mod state;

#[cfg(any(test, feature = "test-server"))]
pub mod test_server;

mod writer;

#[cfg(test)]
mod tests;

pub use cancel::{CancellationToken, cancellation_channel};
pub use engine::{DownloadOutcome, DownloadRequest, Engine, ProgressEvent, RetryConfig};
pub use error::Error;
pub use probe::{Probe, filename_from_response, parse_probe_response, sanitize_filename};
pub use state::{ResumeState, part_path, state_path};
pub use writer::SyncPolicy;
