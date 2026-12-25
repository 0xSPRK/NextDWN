//! Configurable local HTTP/1.1 server used by engine and CLI tests.
//!
//! Supports connection drops, ignoring `Range`, changing `ETag`s, 429/503
//! responses, and malicious `Content-Disposition` filenames. Available only in
//! test code or with the `test-server` feature; never enabled in release builds
//! of the binaries.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const MAX_HEADER_BYTES: usize = 64 * 1024;

/// Recorded HTTP request for assertions in tests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedRequest {
    /// HTTP method.
    pub method: String,
    /// Request target.
    pub path: String,
    /// Lowercased header names and their values.
    pub headers: Vec<(String, String)>,
}

impl RecordedRequest {
    /// Returns the first value of a header, case-insensitively.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Initial configuration of a [`TestServer`].
#[derive(Clone, Debug)]
pub struct TestServerConfig {
    /// Full byte content of the served resource.
    pub body: Vec<u8>,
    /// `ETag` reported by the server.
    pub etag: String,
    /// `Last-Modified` value reported by the server.
    pub last_modified: String,
    /// Raw filename placed in `Content-Disposition`.
    pub disposition_filename: String,
    /// When `false`, no `Content-Disposition` header is sent.
    pub send_content_disposition: bool,
    /// Replaces the `Content-Range` value on `206` responses (malformed-header tests).
    pub content_range_override: Option<String>,
    /// When `true`, always answer `200` with the full body and ignore `Range`.
    pub ignore_range: bool,
    /// Number of body bytes written per write call.
    pub chunk_size: usize,
    /// Delay between body chunks.
    pub chunk_delay: Duration,
    /// Close the connection mid-body after this many bytes (once).
    pub drop_after_bytes: Option<u64>,
    /// Initial requests exempt from `drop_after_bytes`; `1` skips the probe.
    pub skip_first_n_for_drop: usize,
    /// Forced status codes for the next requests (e.g. `429`, `503`).
    pub status_queue: Vec<u16>,
}

impl Default for TestServerConfig {
    fn default() -> Self {
        Self {
            body: (0..65_536u32)
                .map(|i| {
                    let x = i.wrapping_mul(2_654_435_761) >> 16;
                    (x & 0xff) as u8
                })
                .collect(),
            etag: "\"v1\"".to_owned(),
            last_modified: "Wed, 21 Oct 2026 07:28:00 GMT".to_owned(),
            disposition_filename: "test-file.bin".to_owned(),
            send_content_disposition: true,
            content_range_override: None,
            ignore_range: false,
            chunk_size: 4096,
            chunk_delay: Duration::ZERO,
            drop_after_bytes: None,
            skip_first_n_for_drop: 1,
            status_queue: Vec::new(),
        }
    }
}

#[derive(Debug)]
struct ServerState {
    config: TestServerConfig,
    status_queue: VecDeque<u16>,
    drop_after_bytes: Option<u64>,
    requests: Vec<RecordedRequest>,
}

/// Handle to a local test HTTP server.
#[derive(Debug)]
pub struct TestServer {
    addr: SocketAddr,
    state: Arc<Mutex<ServerState>>,
    task: JoinHandle<()>,
}

impl TestServer {
    /// Binds an ephemeral loopback port and starts serving.
    ///
    /// # Errors
    ///
    /// Returns the underlying `std::io::Error` if binding fails.
    pub async fn start(config: TestServerConfig) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(ServerState {
            status_queue: config.status_queue.iter().copied().collect(),
            drop_after_bytes: config.drop_after_bytes,
            config,
            requests: Vec::new(),
        }));
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    handle_connection(stream, state).await;
                });
            }
        });
        Ok(Self { addr, state, task })
    }

    /// URL of the served resource.
    #[must_use]
    pub fn url(&self) -> String {
        self.url_for("resource.bin")
    }

    /// URL for a custom path on this server.
    #[must_use]
    pub fn url_for(&self, path: &str) -> String {
        format!("http://{}/{path}", self.addr)
    }

    /// Replaces the reported `ETag` (used to simulate a changed resource).
    pub fn set_etag(&self, etag: impl Into<String>) {
        if let Ok(mut state) = self.state.lock() {
            state.config.etag = etag.into();
        }
    }

    /// Replaces the new body returned to clients.
    pub fn set_body(&self, body: Vec<u8>) {
        if let Ok(mut state) = self.state.lock() {
            state.config.body = body;
            state.drop_after_bytes = None;
        }
    }

    /// Replaces the forced status queue.
    pub fn set_status_queue(&self, statuses: &[u16]) {
        if let Ok(mut state) = self.state.lock() {
            state.status_queue = statuses.iter().copied().collect();
        }
    }

    /// Disables the mid-body connection drop for subsequent requests.
    pub fn clear_drop(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.drop_after_bytes = None;
        }
    }

    /// Returns all requests received so far.
    #[must_use]
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .lock()
            .map_or_else(|_| Vec::new(), |state| state.requests.clone())
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
}

struct Response {
    status: u16,
    content_range: Option<String>,
    etag: String,
    disposition: String,
    send_disposition: bool,
    body: Vec<u8>,
    chunk_size: usize,
    chunk_delay: Duration,
    drop_after: Option<u64>,
}

async fn handle_connection(mut stream: TcpStream, state: Arc<Mutex<ServerState>>) {
    let Some(request) = read_request(&mut stream).await else {
        return;
    };
    let Some(plan) = build_response(&state, &request) else {
        return;
    };
    send_response(&mut stream, plan, &state).await;
}

async fn read_request(stream: &mut TcpStream) -> Option<HttpRequest> {
    let mut buf = Vec::new();
    let mut temp = [0u8; 4096];
    while !buf.windows(4).any(|window| window == b"\r\n\r\n") {
        match stream.read(&mut temp).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => {
                if buf.len() + n > MAX_HEADER_BYTES {
                    return None;
                }
                buf.extend_from_slice(&temp[..n]);
            }
        }
    }

    let header_end = buf
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or(0);
    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        .collect::<Vec<_>>();
    Some(HttpRequest {
        method,
        path,
        headers,
    })
}

fn build_response(state: &Mutex<ServerState>, request: &HttpRequest) -> Option<Response> {
    let mut guard = state.lock().ok()?;
    guard.requests.push(RecordedRequest {
        method: request.method.clone(),
        path: request.path.clone(),
        headers: request.headers.clone(),
    });

    let config = guard.config.clone();
    if let Some(status) = guard.status_queue.pop_front() {
        return Some(Response {
            status,
            content_range: None,
            etag: config.etag.clone(),
            disposition: config.disposition_filename.clone(),
            send_disposition: config.send_content_disposition,
            body: Vec::new(),
            chunk_size: config.chunk_size,
            chunk_delay: Duration::ZERO,
            drop_after: None,
        });
    }

    let range = header(&request.headers, "range");
    let if_range = header(&request.headers, "if-range");
    let validator_matches = if_range.is_none_or(|value| value == config.etag);
    let start = range
        .and_then(|value| value.strip_prefix("bytes="))
        .and_then(|value| value.split_once('-'))
        .and_then(|(start, _)| start.parse::<u64>().ok());
    let serve_range = !config.ignore_range
        && validator_matches
        && range.is_some()
        && start.is_some_and(|start| start < config.body.len() as u64);

    let (status, cr, body) = if serve_range {
        let start = usize::try_from(start.unwrap_or(0)).unwrap_or(0);
        let end = config.body.len() - 1;
        (
            206u16,
            Some(format!("bytes {start}-{end}/{}", config.body.len())),
            config.body[start..].to_vec(),
        )
    } else {
        (200u16, None, config.body.clone())
    };
    let content_range = if status == 206 {
        config.content_range_override.clone().or(cr)
    } else {
        cr
    };

    Some(Response {
        status,
        content_range,
        etag: config.etag.clone(),
        disposition: config.disposition_filename.clone(),
        send_disposition: config.send_content_disposition,
        body,
        chunk_size: config.chunk_size,
        chunk_delay: config.chunk_delay,
        drop_after: if guard.requests.len() > config.skip_first_n_for_drop {
            guard.drop_after_bytes
        } else {
            None
        },
    })
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

async fn send_response(stream: &mut TcpStream, plan: Response, state: &Mutex<ServerState>) {
    if plan.drop_after.is_some()
        && let Ok(mut guard) = state.lock()
    {
        guard.drop_after_bytes = None;
    }

    let disposition = if plan.send_disposition {
        format!(
            "Content-Disposition: attachment; filename=\"{}\"\r\n",
            plan.disposition
        )
    } else {
        String::new()
    };

    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nETag: {etag}\r\nLast-Modified: Wed, 21 Oct 2026 07:28:00 GMT\r\n{disposition}",
        status = plan.status,
        reason = reason_phrase(plan.status),
        etag = plan.etag,
    );
    match &plan.content_range {
        Some(cr) => {
            let _ = write!(head, "Accept-Ranges: bytes\r\nContent-Range: {cr}\r\n");
        }
        None => head.push_str("Accept-Ranges: none\r\n"),
    }
    if (400..600).contains(&plan.status) {
        head.push_str("Retry-After: 0\r\nContent-Length: 0\r\n\r\n");
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.flush().await;
        return;
    }
    let _ = write!(head, "Content-Length: {}\r\n\r\n", plan.body.len());
    if stream.write_all(head.as_bytes()).await.is_err() {
        return;
    }

    let chunk_size = plan.chunk_size.max(1);
    let mut written = 0u64;
    for piece in plan.body.chunks(chunk_size) {
        if let Some(limit) = plan.drop_after
            && written >= limit
        {
            return;
        }
        let to_write = match plan.drop_after {
            Some(limit) => {
                let remaining =
                    usize::try_from(limit.saturating_sub(written)).unwrap_or(usize::MAX);
                &piece[..piece.len().min(remaining)]
            }
            None => piece,
        };
        if stream.write_all(to_write).await.is_err() || stream.flush().await.is_err() {
            return;
        }
        written += to_write.len() as u64;
        if plan.drop_after.is_some_and(|limit| written >= limit) {
            return;
        }
        if !plan.chunk_delay.is_zero() {
            tokio::time::sleep(plan.chunk_delay).await;
        }
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        206 => "Partial Content",
        404 => "Not Found",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}
