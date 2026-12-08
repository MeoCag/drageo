//! Resolve observed hotspots from the local cache and query the upstream only when needed.

pub use crate::estimate::Fix;
use crate::{
    cache::{Cache, Hotspot, lock_upstream},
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
    resolve(observations, path, endpoint, false)
        .await
        .map(|(fix, _)| fix)
}

pub(crate) async fn resolve(
    observations: Vec<WifiObservation>,
    path: &Path,
    endpoint: Option<&Url>,
    allow_grace: bool,
) -> Result<(Fix, Vec<WifiObservation>)> {
    let observations = deduplicate(observations);
    ensure!(!observations.is_empty(), LookupFailure::NoFix);
    match inspect(path, &observations, allow_grace).await? {
        Resolution::Cached(fix, refresh) => return Ok((fix, refresh)),
        Resolution::Missing { unknown, .. } if unknown.is_empty() => {
            anyhow::bail!(LookupFailure::NoFix)
        }
        Resolution::Missing { .. } => {}
    }
    let endpoint = endpoint.context("Insufficient cached coordinates; set DRAGEO_ENDPOINT or --endpoint to a Cellocation-compatible Wi-Fi endpoint").context(LookupFailure::UpstreamUnavailable)?;
    let _upstream = lock_upstream(path, true)
        .await
        .context(LookupFailure::Cache)?;
    // A concurrent process may have filled the cache while we waited.
    match inspect(path, &observations, allow_grace).await? {
        Resolution::Cached(fix, refresh) => Ok((fix, refresh)),
        Resolution::Missing { anchors, unknown } => {
            ensure!(!unknown.is_empty(), LookupFailure::NoFix);
            let fix = query_upstream(path, Some(anchors), unknown, endpoint)
                .await?
                .context(LookupFailure::NoFix)?;
            Ok((fix, Vec::new()))
        }
    }
}

enum Resolution {
    Cached(Fix, Vec<WifiObservation>),
    Missing {
        anchors: Vec<Anchor>,
        unknown: Vec<WifiObservation>,
    },
}

async fn inspect(
    path: &Path,
    observations: &[WifiObservation],
    allow_grace: bool,
) -> Result<Resolution> {
    let records = Cache::open(path)
        .await
        .with_context(|| format!("Opening cache {}", path.display()))
        .context(LookupFailure::Cache)?
        .lookup(observations)
        .await
        .context(LookupFailure::Cache)?;
    let mut anchors = Vec::new();
    let mut expired_anchors = Vec::new();
    let mut unknown = Vec::new();
    for &observation in observations {
        match records.get(&observation.bssid) {
            Some(Hotspot::Known {
                ap, expired: false, ..
            }) => anchors.push(Anchor {
                ap: *ap,
                observation,
            }),
            Some(Hotspot::Unknown) => {}
            record => {
                if allow_grace && let Some(Hotspot::Known { ap, .. }) = record {
                    expired_anchors.push(Anchor {
                        ap: *ap,
                        observation,
                    });
                }
                if unknown.len() < MAX_REQUESTS {
                    unknown.push(observation);
                }
            }
        }
    }
    let cached = |(fix, cluster): (Fix, Vec<&Anchor>)| {
        let mut refresh = cluster
            .into_iter()
            .map(|anchor| anchor.observation)
            .filter(|obs| allow_grace && records.get(&obs.bssid).is_some_and(Hotspot::refresh_due))
            .collect::<Vec<_>>();
        refresh.sort_unstable_by_key(|obs| (std::cmp::Reverse(obs.signal_percent), obs.bssid));
        refresh.truncate(MAX_REQUESTS);
        Resolution::Cached(fix, refresh)
    };
    if let Some(result) = estimate(&anchors) {
        return Ok(cached(result));
    }
    if !expired_anchors.is_empty() {
        expired_anchors.extend_from_slice(&anchors);
        if let Some(result) = estimate(&expired_anchors) {
            return Ok(cached(result));
        }
    }
    Ok(Resolution::Missing { anchors, unknown })
}

pub(crate) async fn refresh(
    path: &Path,
    observations: Vec<WifiObservation>,
    endpoint: &Url,
) -> Result<()> {
    let Some(_upstream) = lock_upstream(path, false)
        .await
        .context(LookupFailure::Cache)?
    else {
        return Ok(());
    };
    let records = Cache::open(path)
        .await
        .context(LookupFailure::Cache)?
        .lookup(&observations)
        .await
        .context(LookupFailure::Cache)?;
    let due = observations
        .into_iter()
        .filter(|obs| records.get(&obs.bssid).is_some_and(Hotspot::refresh_due))
        .collect::<Vec<_>>();
    if !due.is_empty() {
        query_upstream(path, None, due, endpoint).await?;
    }
    Ok(())
}

/// Query BSSIDs in signal order under a shared deadline. For a foreground lookup,
/// return as soon as there are enough coordinates for a fix.
async fn query_upstream(
    path: &Path,
    mut anchors: Option<Vec<Anchor>>,
    candidates: Vec<WifiObservation>,
    endpoint: &Url,
) -> Result<Option<Fix>> {
    ensure!(
        matches!(endpoint.scheme(), "http" | "https"),
        anyhow::anyhow!("Endpoint must use HTTP or HTTPS")
            .context(LookupFailure::UpstreamUnavailable)
    );
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context(LookupFailure::UpstreamUnavailable)?;
    let mut pending = FuturesUnordered::new();
    let mut candidates = candidates.into_iter();
    let deadline = Instant::now() + LOOKUP_BUDGET;
    let mut quota_available = true;
    let mut last_error = None;
    let mut timed_out = false;
    Cache::open(path)
        .await
        .context(LookupFailure::Cache)?
        .prune()
        .await
        .context(LookupFailure::Cache)?;
    loop {
        while pending.len() < CONCURRENCY && quota_available && Instant::now() < deadline {
            let Some(obs) = candidates.next() else {
                break;
            };
            quota_available = Cache::open(path)
                .await
                .context(LookupFailure::Cache)?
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
                Cache::open(path)
                    .await
                    .context(LookupFailure::Cache)?
                    .store(obs.bssid, ap)
                    .await
                    .context(LookupFailure::Cache)?;
                if let (Some(ap), Some(anchors)) = (ap, &mut anchors) {
                    anchors.push(Anchor {
                        ap,
                        observation: obs,
                    });
                    if let Some((fix, _)) = estimate(anchors) {
                        return Ok(Some(fix));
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
    ensure!(candidates.len() == 0, LookupFailure::UpstreamTimeout);
    Ok(None)
}
