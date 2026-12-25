//! `ndwn` command-line client.

#![forbid(unsafe_code)]

use anyhow::Result;
use clap::Parser;
use std::env::VarError;
use tracing_subscriber::{
    filter::{LevelFilter, Targets},
    fmt,
    prelude::*,
};

#[derive(Debug, Parser)]
#[command(name = "ndwn", version, about = "NextDWN command-line client")]
struct Args;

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

fn main() -> Result<()> {
    let _args = Args::parse();
    init_tracing(LevelFilter::WARN)?;
    tracing::info!("ndwn {} started", env!("CARGO_PKG_VERSION"));
    Ok(())
}
