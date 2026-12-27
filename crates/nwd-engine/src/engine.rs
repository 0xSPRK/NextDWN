//! Single-stream HTTP download loop with retries, timeouts, and resume.

use crate::cancel::{CancellationToken, cancellable};
use crate::error::Error;
use crate::probe::{self, Probe};
use crate::state::{ResumeState, part_path, state_path};
use crate::writer::{PartWriter, SyncPolicy};
use bytes::Bytes;
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_RANGE, ETAG, HeaderMap, HeaderName, HeaderValue, IF_RANGE, RANGE,
};
use reqwest::{Client, Response, StatusCode};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::fs::{self, OpenOptions};
use tokio::sync::mpsc;
use tracing::debug;

/// Retry, backoff, and timeout settings for an [`Engine`].
#[derive(Clone, Debug)]
pub struct RetryConfig {
    /// Maximum number of probe/transfer attempts before giving up.
    pub max_attempts: u32,
    /// Initial exponential backoff delay.
    pub base_delay: Duration,
    /// Upper bound on any retry delay (including `Retry-After`).
    pub max_delay: Duration,
    /// TCP/TLS connection timeout.
    pub connect_timeout: Duration,
    /// Timeout for receiving response headers of one attempt.
    pub request_timeout: Duration,
    /// Timeout for each body chunk.
    pub chunk_timeout: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 6,
            base_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            chunk_timeout: Duration::from_secs(30),
        }
    }
}

/// Progress and durable-state notifications emitted by a download.
#[derive(Clone, Debug)]
pub enum ProgressEvent {
    /// A download started (or restarted after a retry).
    Started {
        /// Sanitized output filename.
        file_name: String,
        /// Total size reported by the server, if known.
        total_size: Option<u64>,
        /// Offset from which this attempt resumed.
        resumed_from: u64,
    },
    /// Another durably synced offset was reached.
    Progress {
        /// Total bytes stored so far.
        downloaded: u64,
        /// Total size reported by the server, if known.
        total: Option<u64>,
    },
    /// Serializable resume state that is already durable on disk.
    State(ResumeState),
    /// The part file was verified and renamed to its final path.
    Completed {
        /// Final path of the downloaded file.
        path: PathBuf,
        /// Verified size in bytes.
        total_size: u64,
    },
}

/// Parameters of one download invocation.
#[derive(Debug)]
pub struct DownloadRequest {
    /// Resource URL.
    pub url: String,
    /// Extra HTTP request headers as `(name, value)` pairs.
    pub headers: Vec<(String, String)>,
    /// Directory for the final file, its `.nwpart`, and its state file.
    pub dir: PathBuf,
    /// Resume state previously emitted in [`ProgressEvent::State`].
    pub resume: Option<ResumeState>,
    /// Bounded channel receiving progress events.
    pub events: mpsc::Sender<ProgressEvent>,
    /// Cancellation token.
    pub cancel: CancellationToken,
}

/// Result of a completed download.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DownloadOutcome {
    /// Sanitized output filename.
    pub file_name: String,
    /// Final path of the downloaded file.
    pub path: PathBuf,
    /// Verified size in bytes.
    pub total_size: u64,
    /// Offset at which the first attempt of this call resumed.
    pub resumed_from: u64,
    /// Number of attempts performed.
    pub attempts: u32,
}

/// File layout and resume state prepared for a single download attempt.
struct Attempt {
    file_name: String,
    final_path: PathBuf,
    part: PathBuf,
    state_file: PathBuf,
    state: ResumeState,
    offset: u64,
}

/// HTTP download engine; independent of database, IPC, and CLI concerns.
#[derive(Debug)]
pub struct Engine {
    client: Client,
    retry: RetryConfig,
    sync: SyncPolicy,
}

impl Engine {
    /// Builds an engine with the given retry, timeout, and sync configuration.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Http`] if the HTTP client cannot be constructed.
    pub fn new(retry: RetryConfig, sync: SyncPolicy) -> Result<Self, Error> {
        install_crypto_provider();
        let client = Client::builder()
            .connect_timeout(retry.connect_timeout)
            .build()?;
        Ok(Self {
            client,
            retry,
            sync,
        })
    }

    /// Runs a single-stream download until completion, cancellation, or failure.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TargetExists`] if the final file already exists,
    /// [`Error::Cancelled`] if cancellation was requested, or the last failure
    /// wrapped in [`Error::RetriesExhausted`].
    pub async fn download(&self, request: DownloadRequest) -> Result<DownloadOutcome, Error> {
        fs::create_dir_all(&request.dir)
            .await
            .map_err(|source| Error::Io {
                path: request.dir.clone(),
                source,
            })?;

        let base_headers = Self::request_headers(&request.headers)?;
        // A malformed or foreign resume state is ignored; the probe decides the filename.
        let resume = request.resume.as_ref().filter(|state| {
            state.url == request.url
                && probe::sanitize_filename(&state.file_name) == state.file_name
        });
        // Offset actually resumed from on the first attempt (a rejected state means zero).
        let mut first_offset: Option<u64> = None;
        // Last durable offset reached inside this call; wins over the caller's state on retries.
        let mut carried_offset: Option<u64> = None;
        let mut last_error: Option<Error> = None;
        for attempt in 1..=self.retry.max_attempts {
            if attempt > 1 {
                self.wait_before_retry(&request, last_error.as_ref(), attempt)
                    .await?;
            }

            let probe = match self.probe_once(&request, &base_headers).await {
                Ok(probe) => probe,
                Err(err) if err.is_retryable() => {
                    last_error = Some(err);
                    continue;
                }
                Err(err) => return Err(err),
            };

            let Attempt {
                file_name,
                final_path,
                part,
                state_file,
                mut state,
                offset,
            } = self
                .prepare_attempt(&request, &probe, resume, carried_offset, &mut first_offset)
                .await?;

            send_event(
                &request,
                ProgressEvent::Started {
                    file_name: file_name.clone(),
                    total_size: probe.total_size,
                    resumed_from: offset,
                },
            )
            .await?;
            send_event(&request, ProgressEvent::State(state.clone())).await?;
            let writer = PartWriter::start(part.clone(), offset, self.sync.clone()).await?;
            match self
                .transfer(&request, &base_headers, &probe, &writer, offset, &mut state)
                .await
            {
                Ok(final_offset) => {
                    return self
                        .complete(
                            &request,
                            &part,
                            &final_path,
                            &state_file,
                            probe.total_size,
                            writer,
                            final_offset,
                            file_name,
                            first_offset.unwrap_or(0),
                            attempt,
                        )
                        .await;
                }
                Err(err) if err.is_retryable() => {
                    debug!(%err, attempt, "download attempt failed, retrying");
                    // Sync pending bytes and close the part file before the next attempt truncates it.
                    let durable = match writer.finish().await {
                        Ok(total) => total,
                        Err(finish_err) => {
                            debug!(%finish_err, "part writer failed during shutdown");
                            state.offset
                        }
                    };
                    state.offset = durable;
                    carried_offset = Some(durable);
                    last_error = Some(err);
                    // Emit the durable offset before backing off so the caller can save state.
                    send_event(&request, ProgressEvent::State(state)).await?;
                }
                Err(err) => {
                    // Sync pending bytes so a later resume starts from durable data,
                    // then surface the failure (cancellation included).
                    let durable = match writer.finish().await {
                        Ok(total) => total,
                        Err(finish_err) => {
                            debug!(%finish_err, "part writer failed during shutdown");
                            state.offset
                        }
                    };
                    state.offset = durable;
                    publish_state_best_effort(&request, state).await;
                    return Err(err);
                }
            }
        }

        Err(exhausted(last_error, self.retry.max_attempts))
    }

    /// Resolves the attempt's paths, reconciles the part file with the chosen
    /// resume offset, and builds the [`ResumeState`] the transfer updates.
    async fn prepare_attempt(
        &self,
        request: &DownloadRequest,
        probe: &Probe,
        resume: Option<&ResumeState>,
        carried_offset: Option<u64>,
        first_offset: &mut Option<u64>,
    ) -> Result<Attempt, Error> {
        let file_name =
            resume.map_or_else(|| probe.file_name.clone(), |state| state.file_name.clone());
        let final_path = request.dir.join(&file_name);
        if ensure_absent(&final_path).await? {
            return Err(Error::TargetExists(final_path));
        }

        let part = part_path(&request.dir, &file_name);
        let state_file = state_path(&request.dir, &file_name);
        let usable_state = resume.filter(|state| probe.matches_state(state, &request.url));
        let desired_offset =
            carried_offset.unwrap_or_else(|| usable_state.map_or(0, |state| state.offset));
        let offset = self
            .prepare_part(&part, desired_offset, &state_file)
            .await?;
        first_offset.get_or_insert(offset);

        let state = ResumeState {
            url: request.url.clone(),
            file_name: file_name.clone(),
            offset,
            total_size: probe.total_size,
            etag: probe.etag.clone(),
            last_modified: probe.last_modified.clone(),
        };
        Ok(Attempt {
            file_name,
            final_path,
            part,
            state_file,
            state,
            offset,
        })
    }

    /// Verifies the finished part file, renames it into place, and reports success.
    #[allow(clippy::too_many_arguments)]
    async fn complete(
        &self,
        request: &DownloadRequest,
        part: &Path,
        final_path: &Path,
        state_file: &Path,
        expected_total: Option<u64>,
        writer: PartWriter,
        final_offset: u64,
        file_name: String,
        resumed_from: u64,
        attempt: u32,
    ) -> Result<DownloadOutcome, Error> {
        let total = writer.finish().await?;
        let meta = fs::metadata(part).await.map_err(|source| Error::Io {
            path: part.to_path_buf(),
            source,
        })?;
        if total != final_offset
            || meta.len() != total
            || expected_total.is_some_and(|expected| expected != total)
        {
            return Err(Error::Incomplete {
                expected: expected_total.unwrap_or(total),
                actual: meta.len(),
            });
        }
        if ensure_absent(final_path).await? {
            return Err(Error::TargetExists(final_path.to_path_buf()));
        }
        fs::rename(part, final_path)
            .await
            .map_err(|source| Error::Io {
                path: final_path.to_path_buf(),
                source,
            })?;
        let _ = fs::remove_file(state_file).await;
        send_event(
            request,
            ProgressEvent::Completed {
                path: final_path.to_path_buf(),
                total_size: total,
            },
        )
        .await?;
        Ok(DownloadOutcome {
            file_name,
            path: final_path.to_path_buf(),
            total_size: total,
            resumed_from,
            attempts: attempt,
        })
    }

    fn request_headers(extra: &[(String, String)]) -> Result<HeaderMap, Error> {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        for (name, value) in extra {
            let key =
                HeaderName::from_bytes(name.as_bytes()).map_err(|source| Error::InvalidHeader {
                    name: name.clone(),
                    reason: source.to_string(),
                })?;
            if [ACCEPT_ENCODING, RANGE, IF_RANGE].contains(&key) {
                return Err(Error::InvalidHeader {
                    name: name.clone(),
                    reason: "managed by the engine".to_owned(),
                });
            }
            let parsed = HeaderValue::from_str(value).map_err(|source| Error::InvalidHeader {
                name: name.clone(),
                reason: source.to_string(),
            })?;
            headers.insert(key, parsed);
        }
        Ok(headers)
    }

    async fn probe_once(
        &self,
        request: &DownloadRequest,
        headers: &HeaderMap,
    ) -> Result<Probe, Error> {
        let mut probe_headers = headers.clone();
        probe_headers.insert(RANGE, HeaderValue::from_static("bytes=0-"));
        let response = self
            .execute(
                request,
                self.client.get(&request.url).headers(probe_headers),
            )
            .await?;
        let probe = probe::parse_probe_response(&response, &request.url)?;
        // Release the probe connection without consuming the body.
        drop(response);
        Ok(probe)
    }

    async fn range_request(
        &self,
        request: &DownloadRequest,
        base_headers: &HeaderMap,
        probe: &Probe,
        offset: u64,
    ) -> Result<Response, Error> {
        let mut headers = base_headers.clone();
        let range = HeaderValue::from_str(&format!("bytes={offset}-")).map_err(|source| {
            Error::InvalidHeader {
                name: RANGE.as_str().to_owned(),
                reason: source.to_string(),
            }
        })?;
        headers.insert(RANGE, range);
        if offset > 0
            && let Some(validator) = probe.if_range()
        {
            let value =
                HeaderValue::from_str(validator).map_err(|source| Error::InvalidHeader {
                    name: IF_RANGE.as_str().to_owned(),
                    reason: source.to_string(),
                })?;
            headers.insert(IF_RANGE, value);
        }
        self.execute(request, self.client.get(&request.url).headers(headers))
            .await
    }

    async fn execute(
        &self,
        request: &DownloadRequest,
        builder: reqwest::RequestBuilder,
    ) -> Result<Response, Error> {
        let result = cancellable(
            &request.cancel,
            tokio::time::timeout(self.retry.request_timeout, builder.send()),
        )
        .await?;
        match result {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(err)) => Err(Error::Http(err)),
            Err(_) => Err(Error::Timeout),
        }
    }

    async fn next_chunk(
        &self,
        request: &DownloadRequest,
        response: &mut Response,
    ) -> Result<Option<Bytes>, Error> {
        let result = cancellable(
            &request.cancel,
            tokio::time::timeout(self.retry.chunk_timeout, response.chunk()),
        )
        .await?;
        match result {
            Ok(Ok(chunk)) => Ok(chunk),
            Ok(Err(err)) => Err(Error::Http(err)),
            Err(_) => Err(Error::Timeout),
        }
    }

    async fn prepare_part(
        &self,
        part: &Path,
        desired_offset: u64,
        state_file: &Path,
    ) -> Result<u64, Error> {
        if desired_offset == 0 {
            return reset_part(part, state_file).await;
        }
        let len = match fs::metadata(part).await {
            Ok(meta) => meta.len(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return reset_part(part, state_file).await;
            }
            Err(source) => {
                return Err(Error::Io {
                    path: part.to_path_buf(),
                    source,
                });
            }
        };
        if len < desired_offset {
            return reset_part(part, state_file).await;
        }
        if len > desired_offset {
            let file = OpenOptions::new()
                .write(true)
                .open(part)
                .await
                .map_err(|source| Error::Io {
                    path: part.to_path_buf(),
                    source,
                })?;
            file.set_len(desired_offset)
                .await
                .map_err(|source| Error::Io {
                    path: part.to_path_buf(),
                    source,
                })?;
            file.sync_data().await.map_err(|source| Error::Io {
                path: part.to_path_buf(),
                source,
            })?;
        }
        Ok(desired_offset)
    }

    #[allow(clippy::too_many_arguments)]
    async fn transfer(
        &self,
        request: &DownloadRequest,
        base_headers: &HeaderMap,
        probe: &Probe,
        writer: &PartWriter,
        initial_offset: u64,
        state: &mut ResumeState,
    ) -> Result<u64, Error> {
        let mut response = self
            .range_request(request, base_headers, probe, initial_offset)
            .await?;
        let status = response.status();
        let content_range = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned);
        let response_etag = probe::header_string(response.headers(), ETAG);
        let content_length = probe::content_length(response.headers());
        let retry_after = probe::retry_after_secs(response.headers());

        match status {
            StatusCode::PARTIAL_CONTENT => {
                let text = content_range
                    .as_deref()
                    .ok_or_else(|| Error::InvalidContentRange("missing header".to_owned()))?;
                let range = probe::parse_content_range(text)?;
                if range.start != Some(initial_offset)
                    || probe
                        .total_size
                        .is_some_and(|total| range.total.is_some_and(|server| server != total))
                {
                    return Err(Error::InvalidContentRange(text.to_owned()));
                }
                if probe.etag.is_some()
                    && response_etag.is_some_and(|etag| Some(etag) != probe.etag)
                {
                    return Err(Error::RestartRequired);
                }
                let expected = match (range.start, range.end) {
                    (Some(start), Some(end)) => Some(end - start + 1),
                    _ => content_length,
                };
                self.stream_body(
                    request,
                    &mut response,
                    writer,
                    initial_offset,
                    state,
                    expected,
                    probe.total_size,
                )
                .await
            }
            StatusCode::OK => {
                if initial_offset > 0 {
                    return Err(Error::RestartRequired);
                }
                self.stream_body(
                    request,
                    &mut response,
                    writer,
                    initial_offset,
                    state,
                    content_length,
                    probe.total_size,
                )
                .await
            }
            StatusCode::RANGE_NOT_SATISFIABLE => {
                if probe.total_size == Some(initial_offset) {
                    return Ok(initial_offset);
                }
                Err(Error::RestartRequired)
            }
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => Err(Error::Status {
                status: status.as_u16(),
                retry_after,
            }),
            other => Err(Error::Status {
                status: other.as_u16(),
                retry_after: None,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_body(
        &self,
        request: &DownloadRequest,
        response: &mut Response,
        writer: &PartWriter,
        initial_offset: u64,
        state: &mut ResumeState,
        expected: Option<u64>,
        total_size: Option<u64>,
    ) -> Result<u64, Error> {
        let mut offset = initial_offset;
        while let Some(chunk) = self.next_chunk(request, response).await? {
            if chunk.is_empty() {
                continue;
            }
            let received = chunk.len() as u64;
            cancellable(&request.cancel, writer.write(chunk)).await??;
            offset += received;
            if expected.is_some_and(|expected| offset - initial_offset > expected)
                || total_size.is_some_and(|total| offset > total)
            {
                return Err(Error::Incomplete {
                    expected: total_size
                        .unwrap_or_else(|| initial_offset + expected.unwrap_or(received)),
                    actual: offset,
                });
            }
            // Publish only offsets the writer has confirmed as synced, never
            // bytes that are still pending in the writer.
            let synced = writer.synced();
            if synced > state.offset {
                state.offset = synced;
                send_event(
                    request,
                    ProgressEvent::Progress {
                        downloaded: synced,
                        total: total_size,
                    },
                )
                .await?;
                send_event(request, ProgressEvent::State(state.clone())).await?;
            }
        }
        if expected.is_some_and(|expected| offset - initial_offset < expected)
            || total_size.is_some_and(|total| offset != total)
        {
            return Err(Error::Incomplete {
                expected: total_size.unwrap_or_else(|| initial_offset + expected.unwrap_or(0)),
                actual: offset,
            });
        }
        Ok(offset)
    }

    async fn wait_before_retry(
        &self,
        request: &DownloadRequest,
        last_error: Option<&Error>,
        attempt: u32,
    ) -> Result<(), Error> {
        let delay = self.backoff(last_error.and_then(Error::retry_after), attempt - 1);
        debug!(?delay, attempt, "waiting before retry");
        cancellable(&request.cancel, tokio::time::sleep(delay)).await?;
        Ok(())
    }

    fn backoff(&self, retry_after: Option<u64>, retry_number: u32) -> Duration {
        probe::retry_delay(
            retry_after,
            self.retry.base_delay,
            self.retry.max_delay,
            retry_number - 1,
        )
    }
}

async fn reset_part(part: &Path, state_file: &Path) -> Result<u64, Error> {
    let _ = fs::remove_file(state_file).await;
    let _ = fs::remove_file(part).await;
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(part)
        .await
        .map_err(|source| Error::Io {
            path: part.to_path_buf(),
            source,
        })?;
    file.sync_data().await.map_err(|source| Error::Io {
        path: part.to_path_buf(),
        source,
    })?;
    Ok(0)
}

async fn ensure_absent(path: &Path) -> Result<bool, Error> {
    fs::try_exists(path).await.map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Installs the `ring` crypto provider once per process.
///
/// reqwest's `rustls-no-provider` feature ships no provider, so one must be
/// installed before the first `Client` is built. `install_default` only fails
/// when a provider is already installed, which is harmless here.
///
/// `ring::default_provider` is deprecated upstream (ring lacks post-quantum
/// key agreement); the replacement is `aws-lc-rs`, which this project
/// deliberately avoids to keep the dependency tree free of C build tooling.
#[allow(
    deprecated,
    reason = "ring is required; aws-lc-rs is deliberately avoided"
)]
fn install_crypto_provider() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        if rustls::crypto::ring::default_provider()
            .install_default()
            .is_err()
        {
            debug!("a rustls crypto provider was already installed");
        }
    });
}

async fn send_event(request: &DownloadRequest, event: ProgressEvent) -> Result<(), Error> {
    cancellable(&request.cancel, request.events.send(event))
        .await?
        .map_err(|_| Error::EventChannelClosed)
}

/// Best-effort state publish used on cancellation/failure paths, where the
/// normal cancellable send would refuse to deliver anything.
async fn publish_state_best_effort(request: &DownloadRequest, state: ResumeState) {
    let send = request.events.send(ProgressEvent::State(state));
    let _ = tokio::time::timeout(Duration::from_millis(500), send).await;
}

fn exhausted(last_error: Option<Error>, attempts: u32) -> Error {
    Error::RetriesExhausted {
        attempts,
        reason: last_error.map_or_else(|| "unknown error".to_owned(), |err| err.to_string()),
    }
}
