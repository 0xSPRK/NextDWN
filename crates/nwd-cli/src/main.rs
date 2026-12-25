//! `ndwn` command-line client.

#![forbid(unsafe_code)]

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::{EnvFilter, fmt};

#[derive(Debug, Parser)]
#[command(name = "ndwn", version, about = "NextDWN command-line client")]
struct Args;

fn main() -> Result<()> {
    let _args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(anyhow::Error::msg)?;
    tracing::info!("ndwn {} started", env!("CARGO_PKG_VERSION"));
    Ok(())
}
