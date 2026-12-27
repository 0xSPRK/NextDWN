//! Serializable resume state and on-disk path helpers.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Suffix of the temporary file that holds downloaded bytes.
pub const PART_SUFFIX: &str = ".nwpart";

/// Suffix of the JSON file holding [`ResumeState`] next to the `.nwpart` file.
pub const STATE_SUFFIX: &str = ".nwpart.state.json";

/// Durable state needed to resume a single-stream download after a restart.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResumeState {
    /// Original download URL.
    pub url: String,
    /// Sanitized output filename.
    pub file_name: String,
    /// Number of bytes durably written to the `.nwpart` file.
    pub offset: u64,
    /// Total size reported by the server, if known.
    pub total_size: Option<u64>,
    /// `ETag` validator of the resource.
    pub etag: Option<String>,
    /// `Last-Modified` validator of the resource.
    pub last_modified: Option<String>,
}

/// Returns the path of the temporary part file for `file_name` in `dir`.
#[must_use]
pub fn part_path(dir: &Path, file_name: &str) -> PathBuf {
    dir.join(format!("{file_name}{PART_SUFFIX}"))
}

/// Returns the path of the resume state file for `file_name` in `dir`.
#[must_use]
pub fn state_path(dir: &Path, file_name: &str) -> PathBuf {
    dir.join(format!("{file_name}{STATE_SUFFIX}"))
}
