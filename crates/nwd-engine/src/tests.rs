//! Integration tests for the download engine against the local test server.

use crate::engine::{DownloadOutcome, DownloadRequest, Engine, ProgressEvent, RetryConfig};
use crate::error::Error;
use crate::probe::{ContentRange, parse_content_range};
use crate::state::{ResumeState, part_path, state_path};
use crate::test_server::{TestServer, TestServerConfig};
use crate::{SyncPolicy, cancellation_channel, sanitize_filename};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::fs;
use tokio::sync::mpsc;

static DIR_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Result<Self, std::io::Error> {
        let dir = std::env::temp_dir().join(format!(
            "nwd-engine-{tag}-{}-{}",
            std::process::id(),
            DIR_COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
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

fn retry_config() -> RetryConfig {
    RetryConfig {
        max_attempts: 5,
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(10),
        ..RetryConfig::default()
    }
}

/// Sync policy for tests: frequent enough that mid-transfer offsets advance.
fn test_sync_policy() -> SyncPolicy {
    SyncPolicy {
        interval: Duration::from_millis(5),
        bytes: 8 * 1024,
    }
}

#[derive(Debug)]
struct Completed {
    outcome: DownloadOutcome,
    events: Vec<ProgressEvent>,
}

/// Runs a download, drains all events, and returns the outcome plus events.
async fn run(
    url: &str,
    dir: &Path,
    resume: Option<ResumeState>,
) -> Result<Result<Completed, Error>, std::io::Error> {
    let engine =
        Engine::new(retry_config(), SyncPolicy::default()).map_err(std::io::Error::other)?;
    let (events_tx, mut events_rx) = mpsc::channel(1024);
    let (_canceller, cancel) = cancellation_channel();
    let request = DownloadRequest {
        url: url.to_owned(),
        headers: vec![("X-Test".to_owned(), "1".to_owned())],
        dir: dir.to_path_buf(),
        resume,
        events: events_tx,
        cancel,
    };
    let handle = tokio::spawn(async move { engine.download(request).await });

    let mut events = Vec::new();
    while let Some(event) = events_rx.recv().await {
        events.push(event);
    }

    let outcome = handle
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?
        .map(|outcome| Completed { outcome, events });
    Ok(outcome)
}

fn assert_outcome(result: Result<Completed, Error>) -> Completed {
    match result {
        Ok(completed) => completed,
        Err(err) => panic!("download failed: {err}"),
    }
}

fn body_of(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| {
            let x = u32::try_from(i).unwrap_or(0).wrapping_mul(2_654_435_761);
            x.to_le_bytes()[i % 4]
        })
        .collect()
}

#[tokio::test]
async fn completes_download_and_sends_expected_headers() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(50_000),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("basic")?;
    let completed = assert_outcome(run(&server.url(), dir.path(), None).await?);

    assert_eq!(completed.outcome.total_size, 50_000);
    assert_eq!(completed.outcome.file_name, "test-file.bin");
    assert_eq!(completed.outcome.attempts, 1);
    assert_eq!(completed.outcome.resumed_from, 0);

    let final_path = dir.path().join("test-file.bin");
    assert!(final_path.is_file());
    assert_eq!(fs::read(&final_path).await?, body_of(50_000));
    assert!(!part_path(dir.path(), "test-file.bin").exists());
    assert!(!state_path(dir.path(), "test-file.bin").exists());

    let requests = server.requests();
    assert!(requests.len() >= 2, "expected probe and data request");
    let probe = &requests[0];
    assert_eq!(probe.header("range"), Some("bytes=0-"));
    assert_eq!(probe.header("accept-encoding"), Some("identity"));
    assert_eq!(probe.header("x-test"), Some("1"));
    assert!(completed.events.iter().any(|event| matches!(
        event,
        ProgressEvent::Completed {
            total_size: 50_000,
            ..
        }
    )));
    Ok(())
}

#[tokio::test]
async fn sanitizes_malicious_disposition_filename() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(1024),
        disposition_filename: r"..\..\..\Windows\System32\evil.dll".to_owned(),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("malicious")?;
    let completed = assert_outcome(run(&server.url(), dir.path(), None).await?);

    assert_eq!(completed.outcome.file_name, "evil.dll");
    let mut entries = fs::read_dir(dir.path()).await?;
    assert_eq!(
        entries
            .next_entry()
            .await?
            .map(|e| e.file_name().to_string_lossy().into_owned()),
        Some("evil.dll".to_owned())
    );
    assert!(entries.next_entry().await?.is_none(), "no extra files");
    Ok(())
}

#[tokio::test]
async fn takes_filename_from_url_when_disposition_missing() -> Result<(), Box<dyn std::error::Error>>
{
    let server = TestServer::start(TestServerConfig {
        body: body_of(2048),
        send_content_disposition: false,
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("urlname")?;
    let url = server.url_for("holiday%20photo.tar");
    let completed = assert_outcome(run(&url, dir.path(), None).await?);

    assert_eq!(completed.outcome.file_name, "holiday photo.tar");
    assert!(dir.path().join("holiday photo.tar").is_file());
    Ok(())
}

#[tokio::test]
async fn resumes_after_connection_drop() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(32_768),
        chunk_size: 1024,
        drop_after_bytes: Some(4096),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("drop")?;
    let completed = assert_outcome(run(&server.url(), dir.path(), None).await?);

    assert_eq!(completed.outcome.total_size, 32_768);
    assert!(completed.outcome.attempts >= 2);
    assert_eq!(
        fs::read(dir.path().join("test-file.bin")).await?,
        body_of(32_768)
    );

    let requests = server.requests();
    let ranges: Vec<&str> = requests
        .iter()
        .filter_map(|request| request.header("range"))
        .collect();
    assert!(
        ranges.contains(&"bytes=4096-"),
        "expected resumed request, got {ranges:?}"
    );
    let Some(resumed) = requests
        .iter()
        .find(|request| request.header("range") == Some("bytes=4096-"))
    else {
        panic!("expected resumed request");
    };
    assert_eq!(resumed.header("if-range"), Some("\"v1\""));
    Ok(())
}

#[tokio::test]
async fn ignores_range_without_appending_stale_bytes() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(4096),
        ignore_range: true,
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("ignore-range")?;

    // Stale part file and state that must not be appended to.
    fs::write(part_path(dir.path(), "test-file.bin"), vec![0xABu8; 2048]).await?;
    let resume = ResumeState {
        url: server.url(),
        file_name: "test-file.bin".to_owned(),
        offset: 2048,
        total_size: Some(4096),
        etag: Some("\"v1\"".to_owned()),
        last_modified: Some("Wed, 21 Oct 2026 07:28:00 GMT".to_owned()),
    };
    fs::write(
        state_path(dir.path(), "test-file.bin"),
        serde_json::to_vec(&resume)?,
    )
    .await?;

    let completed = assert_outcome(run(&server.url(), dir.path(), Some(resume)).await?);

    assert_eq!(completed.outcome.resumed_from, 0);
    assert_eq!(
        fs::read(dir.path().join("test-file.bin")).await?,
        body_of(4096)
    );
    Ok(())
}

#[tokio::test]
async fn changed_etag_restarts_from_zero() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig::default()).await?;
    let dir = TempDir::new("etag-change")?;
    fs::write(part_path(dir.path(), "test-file.bin"), body_of(1024)).await?;
    let resume = ResumeState {
        url: server.url(),
        file_name: "test-file.bin".to_owned(),
        offset: 1024,
        total_size: Some(4096),
        etag: Some("\"old\"".to_owned()),
        last_modified: None,
    };

    let new_body = body_of(8192);
    server.set_etag("\"v2\"");
    server.set_body(new_body.clone());

    let completed = assert_outcome(run(&server.url(), dir.path(), Some(resume)).await?);

    assert_eq!(completed.outcome.resumed_from, 0);
    assert_eq!(completed.outcome.total_size, 8192);
    assert_eq!(fs::read(dir.path().join("test-file.bin")).await?, new_body);
    Ok(())
}

#[tokio::test]
async fn retries_on_429_and_503() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(8192),
        status_queue: vec![429, 503],
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("retry")?;
    let completed = assert_outcome(run(&server.url(), dir.path(), None).await?);

    assert_eq!(completed.outcome.attempts, 3);
    assert_eq!(
        fs::read(dir.path().join("test-file.bin")).await?,
        body_of(8192)
    );
    Ok(())
}

#[tokio::test]
async fn non_retryable_status_stops_immediately() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(8192),
        status_queue: vec![404],
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("not-found")?;
    let result = run(&server.url(), dir.path(), None).await?;

    match result {
        Err(Error::Status { status: 404, .. }) => {}
        other => panic!("expected non-retryable 404, got {other:?}"),
    }
    assert_eq!(server.requests().len(), 1);
    assert!(!dir.path().join("test-file.bin").exists());
    Ok(())
}

#[tokio::test]
async fn refuses_to_overwrite_existing_target() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig::default()).await?;
    let dir = TempDir::new("exists")?;
    fs::write(dir.path().join("test-file.bin"), b"keep me").await?;

    let result = run(&server.url(), dir.path(), None).await?;

    assert!(matches!(result, Err(Error::TargetExists(_))));
    assert_eq!(
        fs::read(dir.path().join("test-file.bin")).await?,
        b"keep me"
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_stops_download() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(2_000_000),
        chunk_size: 8192,
        chunk_delay: Duration::from_millis(50),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("cancel")?;
    let engine = Engine::new(retry_config(), SyncPolicy::default())?;
    let (events_tx, mut events_rx) = mpsc::channel(1024);
    let (canceller, cancel) = cancellation_channel();
    let request = DownloadRequest {
        url: server.url(),
        headers: Vec::new(),
        dir: dir.path().to_path_buf(),
        resume: None,
        events: events_tx,
        cancel,
    };
    let handle = tokio::spawn(async move { engine.download(request).await });

    let mut progress = 0;
    while let Some(event) = events_rx.recv().await {
        if matches!(event, ProgressEvent::Progress { .. }) {
            progress += 1;
            if progress == 2 {
                break;
            }
        }
    }
    canceller.cancel();
    let result = handle.await?;

    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(!dir.path().join("test-file.bin").exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn syncs_bytes_before_publishing_offset() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(200_000),
        chunk_size: 4096,
        // Pace the server so the writer syncs several times mid-transfer.
        chunk_delay: Duration::from_millis(2),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("sync-order")?;
    let engine = Engine::new(retry_config(), test_sync_policy())?;
    let (events_tx, mut events_rx) = mpsc::channel(1024);
    let (_canceller, cancel) = cancellation_channel();
    let part = part_path(dir.path(), "test-file.bin");
    let request = DownloadRequest {
        url: server.url(),
        headers: Vec::new(),
        dir: dir.path().to_path_buf(),
        resume: None,
        events: events_tx,
        cancel,
    };
    let handle = tokio::spawn(async move { engine.download(request).await });

    let mut checked = 0usize;
    while let Some(event) = events_rx.recv().await {
        match &event {
            ProgressEvent::Progress { downloaded, .. } => {
                let len = fs::metadata(&part).await?.len();
                assert!(
                    len >= *downloaded,
                    "part file ({len} bytes) lagged behind published offset {downloaded}"
                );
                checked += 1;
            }
            ProgressEvent::State(state) => {
                let len = fs::metadata(&part).await?.len();
                assert!(len >= state.offset);
                checked += 1;
            }
            ProgressEvent::Completed { .. } => break,
            ProgressEvent::Started { .. } => {}
        }
    }
    handle.await??;

    assert!(checked >= 2, "expected several progress events");
    Ok(())
}

#[tokio::test]
async fn empty_resource_completes() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: Vec::new(),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("empty")?;
    let completed = assert_outcome(run(&server.url(), dir.path(), None).await?);

    assert_eq!(completed.outcome.total_size, 0);
    assert_eq!(
        fs::metadata(dir.path().join("test-file.bin")).await?.len(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn probe_rejects_malformed_content_range() -> Result<(), Box<dyn std::error::Error>> {
    let server = TestServer::start(TestServerConfig {
        body: body_of(4096),
        content_range_override: Some("bytes 10-20/100".to_owned()),
        ..TestServerConfig::default()
    })
    .await?;
    let dir = TempDir::new("bad-range")?;
    let result = run(&server.url(), dir.path(), None).await?;

    assert!(matches!(result, Err(Error::InvalidContentRange(_))));
    assert_eq!(server.requests().len(), 1);
    Ok(())
}

#[test]
fn parses_content_range_headers() {
    match parse_content_range("bytes 0-99/200") {
        Ok(range) => assert_eq!(
            range,
            ContentRange {
                start: Some(0),
                end: Some(99),
                total: Some(200),
            }
        ),
        Err(err) => panic!("valid range rejected: {err}"),
    }
    match parse_content_range("bytes 0-99/*") {
        Ok(range) => assert_eq!(range.total, None),
        Err(err) => panic!("unsized range rejected: {err}"),
    }
    for invalid in ["bytes 99-0/200", "bytes 0-10/10", "0-99/200", "bytes */*"] {
        assert!(
            parse_content_range(invalid).is_err(),
            "invalid range accepted: {invalid}"
        );
    }
}

#[test]
fn sanitizes_untrusted_filenames() {
    assert_eq!(sanitize_filename("../../etc/passwd"), "passwd");
    assert_eq!(
        sanitize_filename(r"..\..\..\Windows\System32\evil.dll"),
        "evil.dll"
    );
    assert_eq!(sanitize_filename("a/b/c.bin"), "c.bin");
    assert_eq!(sanitize_filename("..."), "download");
    assert_eq!(sanitize_filename("CON"), "_CON");
    assert_eq!(sanitize_filename("nul.txt"), "_nul.txt");
    assert_eq!(sanitize_filename("na\u{7}me.txt"), "na_me.txt");
}

#[test]
fn resume_state_roundtrips_through_json() -> Result<(), Box<dyn std::error::Error>> {
    let state = ResumeState {
        url: "http://example.test/file.bin".to_owned(),
        file_name: "file.bin".to_owned(),
        offset: 4096,
        total_size: Some(8192),
        etag: Some("\"v1\"".to_owned()),
        last_modified: None,
    };
    let json = serde_json::to_vec(&state)?;
    let decoded: ResumeState = serde_json::from_slice(&json)?;
    assert_eq!(state, decoded);
    Ok(())
}
