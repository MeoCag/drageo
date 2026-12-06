//! Resolve observed hotspots from the local cache and query the upstream only when needed.

pub use crate::estimate::Fix;
use crate::{
    cache::Cache,
    collect::deduplicate,
    estimate::{Anchor, estimate},
    model::WifiObservation,
    providers::cellocation,
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use reqwest::{Client, Url};
use std::{path::Path, time::Duration};
use tokio::time::{Instant, timeout_at};

const MAX_REQUESTS: usize = 12;
const CONCURRENCY: usize = 2;
const LOOKUP_BUDGET: Duration = Duration::from_secs(5);

/// Failure categories carried through anyhow context to the HTTP boundary.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LookupFailure {
    NoFix,
    Cache,
    UpstreamUnavailable,
    UpstreamTimeout,
    Quota,
}

impl std::fmt::Display for LookupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoFix => "Insufficient corroborating Wi-Fi coordinates in this area",
            Self::Cache => "Location cache unavailable",
            Self::UpstreamUnavailable => "Cellocation lookup failed",
            Self::UpstreamTimeout => "Cellocation lookup deadline exceeded",
            Self::Quota => "Cellocation request quota exhausted",
        })
    }
}

impl std::error::Error for LookupFailure {}

/// Estimate a position from observed BSSIDs using the Turso database at `path`.
/// With `endpoint` set to `None`, a fix requires sufficient unexpired local coordinates.
pub async fn locate(
    observations: Vec<WifiObservation>,
    path: &Path,
    endpoint: Option<&Url>,
) -> Result<Fix> {
    let observations = deduplicate(observations);
    ensure!(!observations.is_empty(), LookupFailure::NoFix);
    let cache = Cache::open(path)
        .await
        .with_context(|| format!("Opening cache {}", path.display()))
        .context(LookupFailure::Cache)?;
    let records = cache
        .lookup(&observations)
        .await
        .context(LookupFailure::Cache)?;
    let mut anchors = Vec::new();
    let mut unknown = Vec::new();
    for obs in observations {
        match records.get(&obs.bssid) {
            Some(Some(ap)) => anchors.push(Anchor {
                ap: *ap,
                signal: obs.signal_percent,
            }),
            Some(None) => {}
            None if unknown.len() < MAX_REQUESTS => unknown.push(obs),
            None => {}
        }
    }
    if let Some(fix) = estimate(&anchors) {
        return Ok(fix);
    }
    ensure!(!unknown.is_empty(), LookupFailure::NoFix);
    let endpoint = endpoint.context("Insufficient cached coordinates; set DRAGEO_ENDPOINT or --endpoint to a Cellocation-compatible Wi-Fi endpoint").context(LookupFailure::UpstreamUnavailable)?;
    if !matches!(endpoint.scheme(), "http" | "https") {
        return Err(anyhow::anyhow!("Endpoint must use HTTP or HTTPS")
            .context(LookupFailure::UpstreamUnavailable));
    }
    query_missing(&cache, anchors, unknown, endpoint).await
}

/// Resolve unknown BSSIDs in signal order under a shared deadline. Recheck the
/// estimate as each result arrives so slower requests cannot delay a usable fix.
async fn query_missing(
    cache: &Cache,
    mut anchors: Vec<Anchor>,
    unknown: Vec<WifiObservation>,
    endpoint: &Url,
) -> Result<Fix> {
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context(LookupFailure::UpstreamUnavailable)?;
    let mut pending = FuturesUnordered::new();
    let mut unknown = unknown.into_iter();
    let deadline = Instant::now() + LOOKUP_BUDGET;
    let mut quota_available = true;
    let mut last_error = None;
    let mut timed_out = false;
    cache.prune().await.context(LookupFailure::Cache)?;
    loop {
        while pending.len() < CONCURRENCY && quota_available && Instant::now() < deadline {
            let Some(obs) = unknown.next() else {
                break;
            };
            quota_available = cache
                .reserve_request()
                .await
                .context(LookupFailure::Cache)?;
            if quota_available {
                let lookup = cellocation::lookup(&client, endpoint.as_str(), obs.bssid);
                pending.push(async move { (obs, lookup.await) });
            }
        }
        let Some((obs, outcome)) = timeout_at(deadline, pending.next())
            .await
            .context(LookupFailure::UpstreamTimeout)?
        else {
            break;
        };
        match outcome {
            Ok(ap) => {
                cache
                    .store(obs.bssid, ap)
                    .await
                    .context(LookupFailure::Cache)?;
                if let Some(ap) = ap {
                    anchors.push(Anchor {
                        ap,
                        signal: obs.signal_percent,
                    });
                    if let Some(fix) = estimate(&anchors) {
                        return Ok(fix);
                    }
                }
            }
            Err(e) => {
                if e.downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    == Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
                {
                    return Err(e.context(LookupFailure::Quota));
                }
                timed_out |= e
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_timeout);
                last_error = Some(e);
            }
        }
    }
    ensure!(quota_available, LookupFailure::Quota);
    if let Some(e) = last_error {
        let failure = if timed_out {
            LookupFailure::UpstreamTimeout
        } else {
            LookupFailure::UpstreamUnavailable
        };
        return Err(e.context(failure));
    }
    ensure!(unknown.len() == 0, LookupFailure::UpstreamTimeout);
    anyhow::bail!(LookupFailure::NoFix)
}
