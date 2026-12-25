//! Initial range probe, header parsing, and filename sanitization.

use crate::{error::Error, state::ResumeState};
use percent_encoding::percent_decode_str;
use reqwest::{Response, Url, header};
use std::time::Duration;

const MAX_FILENAME_LEN: usize = 120;
const DEFAULT_FILENAME: &str = "download";

/// Metadata discovered by the initial `Range: bytes=0-` probe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Probe {
    /// Sanitized filename derived from headers or the URL.
    pub file_name: String,
    /// Total size in bytes, when the server disclosed it.
    pub total_size: Option<u64>,
    /// Whether the server answered the probe with `206 Partial Content`.
    pub accepts_ranges: bool,
    /// `ETag` validator, if present.
    pub etag: Option<String>,
    /// `Last-Modified` validator, if present.
    pub last_modified: Option<String>,
}

impl Probe {
    /// Returns `true` when saved state can safely be continued with this probe result.
    #[must_use]
    pub fn matches_state(&self, state: &ResumeState, url: &str) -> bool {
        state.url == url
            && state.file_name == self.file_name
            && state.etag == self.etag
            && state.last_modified == self.last_modified
            && (self.etag.is_some() || self.last_modified.is_some())
            && self.accepts_ranges
            && self
                .total_size
                .is_some_and(|total| state.total_size.is_none_or(|saved| saved == total))
    }

    /// Validator to send in `If-Range` on a resume request.
    #[must_use]
    pub(crate) fn if_range(&self) -> Option<&str> {
        self.etag.as_deref().or(self.last_modified.as_deref())
    }
}

/// Parsed `Content-Range` header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ContentRange {
    pub(crate) start: Option<u64>,
    pub(crate) end: Option<u64>,
    pub(crate) total: Option<u64>,
}

pub(crate) fn parse_content_range(value: &str) -> Result<ContentRange, Error> {
    let invalid = || Error::InvalidContentRange(value.to_owned());
    let rest = value.strip_prefix("bytes ").ok_or_else(invalid)?;
    let (range_part, total_part) = rest.split_once('/').ok_or_else(invalid)?;

    let total = if total_part == "*" {
        None
    } else {
        Some(total_part.parse::<u64>().map_err(|_| invalid())?)
    };

    let (start, end) = if range_part == "*" {
        (None, None)
    } else {
        let (start_part, end_part) = range_part.split_once('-').ok_or_else(invalid)?;
        (
            Some(start_part.parse::<u64>().map_err(|_| invalid())?),
            Some(end_part.parse::<u64>().map_err(|_| invalid())?),
        )
    };

    if let (Some(start), Some(end)) = (start, end)
        && start > end
    {
        return Err(invalid());
    }
    if let (Some(end), Some(total)) = (end, total)
        && end >= total
    {
        return Err(invalid());
    }
    if let (None, None) = (start, end)
        && total.is_none()
    {
        return Err(invalid());
    }

    Ok(ContentRange { start, end, total })
}

pub(crate) fn content_length(headers: &header::HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

pub(crate) fn retry_after_secs(headers: &header::HeaderMap) -> Option<u64> {
    headers
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
}

pub(crate) fn header_string(
    headers: &header::HeaderMap,
    name: header::HeaderName,
) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

/// Extracts probe metadata from the server's response to `Range: bytes=0-`.
///
/// # Errors
///
/// Returns [`Error::Status`] for unexpected status codes and
/// [`Error::InvalidContentRange`] for a malformed `206` response.
pub fn parse_probe_response(response: &Response, url: &str) -> Result<Probe, Error> {
    let status = response.status().as_u16();
    let headers = response.headers();
    match status {
        200 | 206 => {}
        429 | 503 => {
            return Err(Error::Status {
                status,
                retry_after: retry_after_secs(headers),
            });
        }
        _ => {
            return Err(Error::Status {
                status,
                retry_after: None,
            });
        }
    }

    let total_size = if status == 206 {
        let content_range = headers
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Error::InvalidContentRange("missing header".to_owned()))?;
        let range = parse_content_range(content_range)?;
        if range.start != Some(0) || range.end.is_none() || range.total == Some(0) {
            return Err(Error::InvalidContentRange(content_range.to_owned()));
        }
        range.total.or_else(|| content_length(headers))
    } else {
        content_length(headers)
    };

    let disposition = headers
        .get(header::CONTENT_DISPOSITION)
        .and_then(|value| value.to_str().ok());

    Ok(Probe {
        file_name: filename_from_response(url, disposition),
        total_size,
        accepts_ranges: status == 206,
        etag: header_string(headers, header::ETAG),
        last_modified: header_string(headers, header::LAST_MODIFIED),
    })
}

/// Chooses a safe basename from `Content-Disposition` or the URL path.
#[must_use]
pub fn filename_from_response(url: &str, disposition: Option<&str>) -> String {
    if let Some(name) = disposition.and_then(parse_disposition_filename) {
        return sanitize_filename(&name);
    }
    let segment = Url::parse(url).ok().and_then(|parsed| {
        parsed
            .path_segments()
            .and_then(|mut segments| segments.next_back().map(ToOwned::to_owned))
    });
    let from_url = match segment {
        Some(segment) => percent_decode_str(&segment)
            .decode_utf8_lossy()
            .into_owned(),
        None => String::new(),
    };
    sanitize_filename(&from_url)
}

fn parse_disposition_filename(disposition: &str) -> Option<String> {
    let mut preferred = None;
    let mut fallback = None;
    for part in disposition.split(';').skip(1) {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim();
        if key == "filename*" {
            // RFC 5987: charset'language'percent-encoded-value
            if let Some((_, rest)) = value.split_once('\'')
                && let Some((_, encoded)) = rest.split_once('\'')
            {
                preferred = Some(percent_decode_str(encoded).decode_utf8_lossy().into_owned());
            }
        } else if key == "filename" {
            fallback = Some(unquote(value));
        }
    }
    preferred.or(fallback)
}

fn unquote(value: &str) -> String {
    let value = value.trim();
    let unquoted = value
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(value);
    unquoted.replace("\\\"", "\"").replace("\\\\", "\\")
}

/// Sanitizes any untrusted filename into a single safe basename.
#[must_use]
pub fn sanitize_filename(raw: &str) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("");
    let mut cleaned = String::with_capacity(base.len().min(MAX_FILENAME_LEN));
    for ch in base.chars() {
        if ch.is_control() || matches!(ch, '/' | '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*') {
            cleaned.push('_');
        } else {
            cleaned.push(ch);
        }
    }
    let trimmed = cleaned
        .trim_matches(|ch: char| ch == '.' || ch.is_whitespace())
        .chars()
        .take(MAX_FILENAME_LEN)
        .collect::<String>();
    let trimmed = trimmed.trim_matches(|ch: char| ch == '.' || ch.is_whitespace());
    if trimmed.is_empty() {
        return DEFAULT_FILENAME.to_owned();
    }
    let stem = trimmed.split('.').next().unwrap_or("").to_ascii_uppercase();
    if is_windows_reserved(&stem) {
        return format!("_{trimmed}");
    }
    trimmed.to_owned()
}

fn is_windows_reserved(stem: &str) -> bool {
    matches!(stem, "CON" | "PRN" | "AUX" | "NUL")
        || matches!(
            stem,
            "COM1"
                | "COM2"
                | "COM3"
                | "COM4"
                | "COM5"
                | "COM6"
                | "COM7"
                | "COM8"
                | "COM9"
                | "LPT1"
                | "LPT2"
                | "LPT3"
                | "LPT4"
                | "LPT5"
                | "LPT6"
                | "LPT7"
                | "LPT8"
                | "LPT9"
        )
}

/// Converts a `Retry-After` value in seconds into a duration.
#[must_use]
pub(crate) fn retry_delay(
    secs: Option<u64>,
    base: Duration,
    max: Duration,
    attempt: u32,
) -> Duration {
    secs.map_or_else(
        || {
            base.saturating_mul(2u32.saturating_pow(attempt.min(8)))
                .min(max)
        },
        |secs| Duration::from_secs(secs).min(max),
    )
}
