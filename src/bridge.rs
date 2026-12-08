//! Ichnaea-compatible HTTP service for GeoClue, activated per connection by systemd.

use crate::{
    cache::Cache,
    locate::{LookupFailure, refresh, resolve},
    model::WifiObservation,
};
use anyhow::{Context, Result, ensure};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, os::fd::AsFd, path::Path, time::Duration};

const MAX_OBSERVATION_AGE_MS: u64 = 30_000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Query {
    #[serde(default)]
    wifi_access_points: Vec<Hotspot>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hotspot {
    #[serde(default)]
    mac_address: String,
    signal_strength: Option<i32>,
    age: Option<u64>,
}

impl Hotspot {
    /// Map Ichnaea dBm to a relative weight for the existing estimator.
    fn observation(self) -> Option<WifiObservation> {
        if self.age.is_some_and(|age| age > MAX_OBSERVATION_AGE_MS) {
            return None;
        }
        let bssid = self.mac_address.replace('-', ":").parse().ok()?;
        let signal_percent = self
            .signal_strength
            .map_or(50, |dbm| ((dbm.clamp(-95, -30) + 95) * 100 / 65) as u8);
        Some(WifiObservation {
            bssid,
            signal_percent,
        })
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Payload<'a> {
    Stats {
        status: &'a str,
        cached: i64,
        hits: i64,
        #[serde(rename = "quotaUsed")]
        quota_used: i64,
    },
    Position {
        location: Coordinates,
        accuracy: f64,
    },
    Error {
        error: ErrorBody<'a>,
    },
}

#[derive(Serialize)]
struct Coordinates {
    lat: f64,
    lng: f64,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: u16,
    message: &'a str,
}

type HttpResponse = Response<Full<Bytes>>;

/// Serialize explicitly so a failed serialization is handled as an HTTP error.
fn json_response(status: StatusCode, payload: Payload<'_>) -> Result<HttpResponse> {
    let (status, body) = match serde_json::to_vec(&payload) {
        Ok(body) => (status, Bytes::from(body)),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Bytes::from_static(br#"{"error":{"code":500,"message":"internalError"}}"#),
        ),
    };
    Ok(Response::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(Full::new(body))?)
}

fn error(status: StatusCode, message: &str) -> Result<HttpResponse> {
    json_response(
        status,
        Payload::Error {
            error: ErrorBody {
                code: status.as_u16(),
                message,
            },
        },
    )
}

/// Keep infrastructure failures distinct from an ordinary miss. Send details to
/// the journal and return only stable error labels to the client.
fn lookup_error(cause: anyhow::Error) -> Result<HttpResponse> {
    let (status, message) = match cause.downcast_ref::<LookupFailure>() {
        Some(LookupFailure::NoFix) => return error(StatusCode::NOT_FOUND, "notFound"),
        Some(LookupFailure::Cache) => (StatusCode::SERVICE_UNAVAILABLE, "cacheUnavailable"),
        Some(LookupFailure::UpstreamUnavailable) => {
            (StatusCode::BAD_GATEWAY, "upstreamUnavailable")
        }
        Some(LookupFailure::UpstreamTimeout) => (StatusCode::GATEWAY_TIMEOUT, "upstreamTimeout"),
        Some(LookupFailure::Quota) => (StatusCode::TOO_MANY_REQUESTS, "rateLimitExceeded"),
        None => (StatusCode::INTERNAL_SERVER_ERROR, "internalError"),
    };
    // Journal output is best-effort, including when stderr is closed.
    use std::io::Write;
    let _ = writeln!(
        std::io::stderr().lock(),
        "Location lookup failed ({status}): {cause:#}"
    );
    error(status, message)
}

async fn handle(
    request: Request<Incoming>,
    path: &Path,
    endpoint: Option<&Url>,
    refresh_due: &RefCell<Vec<WifiObservation>>,
) -> Result<HttpResponse> {
    match (request.method(), request.uri().path()) {
        (&Method::GET, "/") => {
            let stats = async { Cache::open(path).await?.stats().await }.await;
            match stats {
                Ok((cached, hits, quota)) => json_response(
                    StatusCode::OK,
                    Payload::Stats {
                        status: "ok",
                        cached,
                        hits,
                        quota_used: quota,
                    },
                ),
                Err(e) => lookup_error(e.context(LookupFailure::Cache)),
            }
        }
        (&Method::POST, "/v1/geolocate" | "/v2/geolocate") => {
            let Ok(body) = Limited::new(request.into_body(), 128 * 1024)
                .collect()
                .await
            else {
                return error(StatusCode::PAYLOAD_TOO_LARGE, "requestTooLarge");
            };
            let Ok(query) = serde_json::from_slice::<Query>(&body.to_bytes()) else {
                return error(StatusCode::BAD_REQUEST, "parseError");
            };
            let observations = query
                .wifi_access_points
                .into_iter()
                .filter_map(Hotspot::observation)
                .collect();
            match resolve(observations, path, endpoint, true).await {
                Ok((fix, due)) => {
                    refresh_due.replace(due);
                    json_response(
                        StatusCode::OK,
                        Payload::Position {
                            location: Coordinates {
                                lat: fix.latitude,
                                lng: fix.longitude,
                            },
                            accuracy: fix.accuracy_m,
                        },
                    )
                }
                Err(e) => lookup_error(e),
            }
        }
        (_, "/" | "/v1/geolocate" | "/v2/geolocate") => {
            error(StatusCode::METHOD_NOT_ALLOWED, "methodNotAllowed")
        }
        _ => error(StatusCode::NOT_FOUND, "notFound"),
    }
}

/// Serve the loopback TCP stream supplied on stdin by a systemd Accept=yes socket.
/// Finish any scheduled refresh after sending the response and closing the connection.
///
/// This entry point owns the I/O runtime and returns an error when nested inside
/// another Tokio runtime.
pub fn serve(path: &Path, endpoint: Option<&Url>) -> Result<()> {
    ensure!(
        tokio::runtime::Handle::try_current().is_err(),
        "The HTTP bridge must start outside a Tokio runtime"
    );
    let stream = std::net::TcpStream::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    ensure!(
        stream.local_addr()?.ip().is_loopback() && stream.peer_addr()?.ip().is_loopback(),
        "Expected an accepted loopback TCP socket on stdin"
    );
    stream.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("Starting HTTP I/O runtime")?;
    runtime.block_on(async {
        // from_std requires the active runtime to have I/O explicitly enabled.
        let io = TokioIo::new(tokio::net::TcpStream::from_std(stream)?);
        let refresh_due = RefCell::new(Vec::new());
        let service = service_fn(|request| handle(request, path, endpoint, &refresh_due));
        tokio::time::timeout(
            Duration::from_secs(20),
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(io, service),
        )
        .await??;
        let due = refresh_due.into_inner();
        if let Some(endpoint) = endpoint
            && !due.is_empty()
        {
            let result = tokio::time::timeout(Duration::from_secs(6), refresh(path, due, endpoint))
                .await
                .context("Wi-Fi cache refresh timed out")
                .and_then(|result| result);
            if let Err(cause) = result {
                use std::io::Write;
                let _ = writeln!(
                    std::io::stderr().lock(),
                    "Wi-Fi cache refresh failed: {cause:#}"
                );
            }
        }
        Ok(())
    })
}

/// Import the legacy bridge's local JSON file without contacting the upstream.
pub async fn import_go_cache(file: &Path, path: &Path) -> Result<u64> {
    Cache::open(path).await?.import(file).await
}
