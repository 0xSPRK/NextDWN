//! Kills the `ndwn` binary mid-download and verifies the resumed file hash.

use nwd_engine::state::{STATE_SUFFIX, part_path};
use nwd_engine::test_server::{TestServer, TestServerConfig};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

// The body is large and the server is slow enough that the first run outlasts
// the engine's default 1 s sync interval, so a non-zero offset is durable (and
// saved to the state file) before the process is killed.
const BODY_SIZE: usize = 8 * 1024 * 1024;
const KILL_AFTER_BYTES: u64 = 4 * 1024 * 1024;

fn body() -> Vec<u8> {
    (0..BODY_SIZE)
        .map(|i| {
            let x = u32::try_from(i).unwrap_or(0).wrapping_mul(2_654_435_761);
            x.to_le_bytes()[i % 4]
        })
        .collect()
}

fn sha256(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for byte in &digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> std::io::Result<Self> {
        let dir = std::env::temp_dir().join(format!("ndwn-kill-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn part_len(dir: &Path, file_name: &str) -> u64 {
    std::fs::metadata(part_path(dir, file_name)).map_or(0, |meta| meta.len())
}

fn state_files(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(STATE_SUFFIX))
        })
        .collect()
}

/// Returns the `offset` from the single resume-state file in `dir`, if present.
fn saved_offset(dir: &Path) -> Option<u64> {
    let path = state_files(dir).into_iter().next()?;
    let text = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    value.get("offset")?.as_u64()
}

/// Parses the start offset out of a `Range: bytes=<start>-` header value.
fn range_start(value: &str) -> Option<u64> {
    value
        .strip_prefix("bytes=")?
        .split_once('-')
        .and_then(|(start, _)| start.parse::<u64>().ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_process_resumes_and_matches_hash() -> Result<(), Box<dyn std::error::Error>> {
    let expected = body();
    let server = TestServer::start(TestServerConfig {
        body: expected.clone(),
        disposition_filename: "killed.bin".to_owned(),
        chunk_size: 64 * 1024,
        chunk_delay: Duration::from_millis(20),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("resume")?;
    let final_path = dir.path().join("killed.bin");

    // First run: kill the process once a non-zero offset is durable and saved.
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_ndwn"))
        .args(["get", &server.url(), "-o"])
        .arg(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let deadline = Instant::now() + Duration::from_secs(60);
    let progress = loop {
        if Instant::now() > deadline {
            child.kill().await?;
            panic!("download did not reach a durable non-zero offset in time");
        }
        let len = part_len(dir.path(), "killed.bin");
        // Wait until the part file grew past the kill threshold AND the engine
        // synced at least one non-zero offset that the CLI persisted.
        if len >= KILL_AFTER_BYTES && saved_offset(dir.path()).is_some_and(|offset| offset > 0) {
            break len;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    child.kill().await?;
    let status = child.wait().await?;
    assert!(
        !status.success(),
        "killed process must not exit successfully"
    );

    let stored = saved_offset(dir.path()).ok_or("resume state file must exist after the kill")?;
    assert!(
        stored > 0,
        "saved offset must be non-zero to prove a real resume"
    );
    assert!(
        stored <= part_len(dir.path(), "killed.bin"),
        "published offset {stored} exceeds stored bytes"
    );

    // Second run: resume from the state file and finish.
    let requests_before = server.requests().len();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_ndwn"))
        .args(["get", &server.url(), "-o"])
        .arg(dir.path())
        .stderr(Stdio::null())
        .output()
        .await?;
    assert!(
        output.status.success(),
        "resumed download failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(final_path.is_file());
    assert!(!part_path(dir.path(), "killed.bin").exists());
    assert!(
        state_files(dir.path()).is_empty(),
        "state file must be removed"
    );

    // The server must have seen a resumed request starting past zero; a fresh
    // download would also match the hash, so this is what proves the resume.
    let resumed_ranges: Vec<u64> = server.requests()[requests_before..]
        .iter()
        .filter_map(|request| request.header("range"))
        .filter_map(range_start)
        .collect();
    assert!(
        resumed_ranges.iter().any(|start| *start > 0),
        "server never saw a non-zero Range after restart; ranges: {resumed_ranges:?}"
    );

    let bytes = std::fs::read(&final_path)?;
    assert_eq!(
        sha256(&bytes),
        sha256(&expected),
        "hash mismatch after resume"
    );
    assert!(progress >= KILL_AFTER_BYTES);
    Ok(())
}
