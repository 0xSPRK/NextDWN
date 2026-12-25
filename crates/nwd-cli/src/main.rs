//! `ndwn` command-line client.

#![forbid(unsafe_code)]

use anyhow::Result;
use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "ndwn", version, about = "NextDWN command-line client")]
struct Args;

fn main() -> Result<()> {
    let _args = Args::parse();
    tracing_subscriber::fmt()
        .try_init()
        .map_err(anyhow::Error::msg)?;
    tracing::info!("ndwn {} started", env!("CARGO_PKG_VERSION"));
    Ok(())
}
