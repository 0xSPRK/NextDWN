//! `nwdd` daemon binary.

#![forbid(unsafe_code)]

use anyhow::Result;
use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "nwdd", version, about = "NextDWN background daemon")]
struct Args;

fn main() -> Result<()> {
    let _args = Args::parse();
    tracing_subscriber::fmt()
        .try_init()
        .map_err(anyhow::Error::msg)?;
    tracing::info!("nwdd {} started", env!("CARGO_PKG_VERSION"));
    Ok(())
}
