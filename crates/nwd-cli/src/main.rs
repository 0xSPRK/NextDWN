//! `ndwn` command-line client.

#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use nwd_engine::state::{ResumeState, STATE_SUFFIX};
use nwd_engine::{
    DownloadRequest, Engine, Error, ProgressEvent, RetryConfig, SyncPolicy, cancellation_channel,
    state_path,
};
use std::env::VarError;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::mpsc;
use tracing::debug;
use tracing_subscriber::{
    filter::{LevelFilter, Targets},
    fmt,
    prelude::*,
};

const EVENT_CHANNEL_CAPACITY: usize = 64;
/// Minimum durable-offset advance between two resume-state file writes.
const STATE_SAVE_INTERVAL: u64 = 256 * 1024;

#[derive(Debug, Parser)]
#[command(name = "ndwn", version, about = "NextDWN command-line client")]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Download a single file without the daemon (temporary command).
    Get {
        /// HTTP(S) URL of the resource.
        url: String,
        /// Directory for the downloaded file and its resume state.
        #[arg(short = 'o', long = "output")]
        output: PathBuf,
    },
}

fn init_tracing(default_level: LevelFilter) -> Result<()> {
    let default_filter = || Targets::new().with_default(default_level);
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) if !value.trim().is_empty() => match value.parse::<Targets>() {
            Ok(targets) => targets,
            Err(err) => {
                eprintln!(
                    "warning: invalid RUST_LOG value ({err}); using default level {default_level}"
                );
                default_filter()
            }
        },
        Ok(_) | Err(VarError::NotPresent) => default_filter(),
        Err(VarError::NotUnicode(_)) => {
            eprintln!("warning: RUST_LOG is not valid UTF-8; using default level {default_level}");
            default_filter()
        }
    };

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt::layer().with_writer(std::io::stderr))
        .try_init()
        .map_err(anyhow::Error::msg)
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing(LevelFilter::WARN)?;
    let args = Args::parse();
    tracing::info!("ndwn {} started", env!("CARGO_PKG_VERSION"));

    match args.command {
        Some(Command::Get { url, output }) => run_get(url, output).await,
        None => Ok(()),
    }
}

async fn run_get(url: String, output: PathBuf) -> Result<()> {
    let resume = load_resume_state(&output, &url).await?;
    if let Some(state) = &resume {
        debug!(offset = state.offset, "resuming from saved state");
    }

    let engine = Engine::new(RetryConfig::default(), SyncPolicy::default())?;
    let (events_tx, mut events_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
    let (canceller, cancel) = cancellation_channel();
    let request = DownloadRequest {
        url: url.clone(),
        headers: Vec::new(),
        dir: output.clone(),
        resume,
        events: events_tx,
        cancel,
    };

    let download = tokio::spawn(async move { engine.download(request).await });
    let mut completed = false;
    let mut last_saved_offset: Option<u64> = None;

    loop {
        tokio::select! {
            event = events_rx.recv() => match event {
                Some(ProgressEvent::State(state)) if !completed => {
                    let due = last_saved_offset
                        .is_none_or(|last| state.offset >= last + STATE_SAVE_INTERVAL);
                    if due {
                        save_resume_state(&output, &state).await?;
                        last_saved_offset = Some(state.offset);
                    }
                }
                Some(ProgressEvent::Progress { downloaded, total }) => {
                    debug!(downloaded, ?total, "progress");
                }
                Some(ProgressEvent::Started { file_name, resumed_from, .. }) => {
                    debug!(%file_name, resumed_from, "started");
                }
                Some(ProgressEvent::Completed { path, total_size }) => {
                    println!("{}", path.display());
                    debug!(%total_size, "completed");
                    completed = true;
                }
                Some(ProgressEvent::State(_)) => {}
                None => break,
            },
            result = tokio::signal::ctrl_c() => {
                if result.is_ok() {
                    eprintln!("cancelling download");
                    canceller.cancel();
                }
            }
        }
    }

    match download.await {
        Ok(Ok(_)) => {
            // A state write may still land after the engine deleted it; clean up deterministically.
            remove_state_files(&output).await?;
            Ok(())
        }
        Ok(Err(Error::Cancelled)) => {
            eprintln!("download cancelled");
            Ok(())
        }
        Ok(Err(err)) => Err(err.into()),
        Err(err) => Err(err).context("download task panicked"),
    }
}

/// Removes resume-state files left in `dir` after a successful download.
async fn remove_state_files(dir: &Path) -> Result<()> {
    let mut entries = match fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(source).with_context(|| format!("cannot read {}", dir.display()));
        }
    };
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let removable = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name.ends_with(STATE_SUFFIX) || name.ends_with(".nwpart.state.tmp")
            });
        if removable {
            let _ = fs::remove_file(&path).await;
        }
    }
    Ok(())
}

/// Finds a saved state file in `dir` whose URL matches `url`.
async fn load_resume_state(dir: &Path, url: &str) -> Result<Option<ResumeState>> {
    let mut entries = match fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(source).with_context(|| format!("cannot read {}", dir.display()));
        }
    };

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let is_state = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(STATE_SUFFIX));
        if !is_state {
            continue;
        }
        let Ok(text) = fs::read_to_string(&path).await else {
            continue;
        };
        let Ok(state) = serde_json::from_str::<ResumeState>(&text) else {
            continue;
        };
        if state.url == url {
            return Ok(Some(state));
        }
    }
    Ok(None)
}

/// Atomically replaces the resume state file next to the `.nwpart` file.
async fn save_resume_state(dir: &Path, state: &ResumeState) -> Result<()> {
    let path = state_path(dir, &state.file_name);
    let tmp = path.with_extension("tmp");
    let json = serde_json::to_vec(state)?;
    fs::write(&tmp, json).await?;
    let _ = fs::remove_file(&path).await;
    fs::rename(&tmp, &path).await?;
    Ok(())
}
