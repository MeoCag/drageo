//! One-shot command-line interface for Wi-Fi scanning and WGS84 location estimates.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use drageo::{collect::read_wifi_observations, config::default_cache_path, locate::locate};
use reqwest::Url;
use std::{
    io::{self, Write},
    path::PathBuf,
    time::Duration,
};
use tokio::time::timeout;

#[derive(Parser)]
#[command(
    version,
    about = "Locate a Linux device using nearby Wi-Fi access points"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Serve one HTTP connection accepted by the systemd user socket.
    Serve {
        #[arg(long, env = "DRAGEO_ENDPOINT")]
        endpoint: Option<Url>,
        #[arg(long, env = "DRAGEO_CACHE")]
        cache: Option<PathBuf>,
    },
    /// Seed the Turso database from a cellocation-bridge cache.json file.
    ImportGoCache {
        file: PathBuf,
        #[arg(long, env = "DRAGEO_CACHE")]
        cache: Option<PathBuf>,
    },
    /// List recently observed Wi-Fi access points, strongest first.
    Scan,
    /// Estimate WGS84 coordinates using the local cache and a Cellocation-compatible relay.
    Locate {
        /// Full Wi-Fi lookup URL of the fixed-IP relay.
        #[arg(long, env = "DRAGEO_ENDPOINT")]
        endpoint: Option<Url>,
        /// Path to the local Turso cache.
        #[arg(long, env = "DRAGEO_CACHE")]
        cache: Option<PathBuf>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("Starting command runtime")
    };
    match cli.command.unwrap_or(Command::Scan) {
        Command::Serve { cache, endpoint } => drageo::bridge::serve(
            &cache.map_or_else(default_cache_path, Ok)?,
            endpoint.as_ref(),
        ),
        Command::ImportGoCache { file, cache } => runtime()?.block_on(async {
            let count =
                drageo::bridge::import_go_cache(&file, &cache.map_or_else(default_cache_path, Ok)?)
                    .await?;
            writeln!(io::stdout().lock(), "Imported {count} entries")?;
            Ok(())
        }),
        Command::Scan => runtime()?.block_on(async {
            let observations = scan().await?;
            let mut out = io::BufWriter::new(io::stdout().lock());
            writeln!(out, "Found {} unique access points", observations.len())?;
            for o in observations {
                writeln!(out, "BSSID: {}, signal: {}%", o.bssid, o.signal_percent)?;
            }
            out.flush()?;
            Ok(())
        }),
        Command::Locate { cache, endpoint } => runtime()?.block_on(async {
            let observations = scan().await?;
            let path = cache.map_or_else(default_cache_path, Ok)?;
            let fix = timeout(
                Duration::from_secs(14),
                locate(observations, &path, endpoint.as_ref()),
            )
            .await
            .context("Location lookup timed out")??;
            let mut out = io::stdout().lock();
            serde_json::to_writer(&mut out, &fix)?;
            writeln!(out)?;
            Ok(())
        }),
    }
}

async fn scan() -> Result<Vec<drageo::model::WifiObservation>> {
    timeout(Duration::from_secs(12), read_wifi_observations())
        .await
        .context("Wi-Fi collection timed out")?
}
