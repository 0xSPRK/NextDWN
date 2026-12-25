//! Kills the `ndwn` binary mid-download and verifies the resumed file hash.

use nwd_engine::state::{STATE_SUFFIX, part_path};
use nwd_engine::test_server::{TestServer, TestServerConfig};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

const BODY_SIZE: usize = 4 * 1024 * 1024;
const KILL_AFTER_BYTES: u64 = 1024 * 1024;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_process_resumes_and_matches_hash() -> Result<(), Box<dyn std::error::Error>> {
    let expected = body();
    let server = TestServer::start(TestServerConfig {
        body: expected.clone(),
        disposition_filename: "killed.bin".to_owned(),
        chunk_size: 32 * 1024,
        chunk_delay: Duration::from_millis(5),
        drop_after_bytes: Some(128 * 1024),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("resume")?;
    let final_path = dir.path().join("killed.bin");

    // First run: kill the process after it durably stored some bytes.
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
            panic!("download did not progress before timeout");
        }
        let len = part_len(dir.path(), "killed.bin");
        if len >= KILL_AFTER_BYTES {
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

    let state = state_files(dir.path())
        .into_iter()
        .next()
        .ok_or("resume state file must exist after the kill")?;
    let saved: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&state)?)?;
    let saved_offset = saved["offset"].as_u64().unwrap_or(0);
    assert!(
        saved_offset <= part_len(dir.path(), "killed.bin"),
        "published offset {saved_offset} exceeds stored bytes"
    );

    // Second run: resume from the state file and finish.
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

    let bytes = std::fs::read(&final_path)?;
    assert_eq!(
        sha256(&bytes),
        sha256(&expected),
        "hash mismatch after resume"
    );
    assert!(progress >= KILL_AFTER_BYTES);
    Ok(())
}
