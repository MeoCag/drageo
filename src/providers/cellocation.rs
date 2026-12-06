//! Client for Cellocation's single-hotspot Wi-Fi lookup API.

use crate::model::{AccessPoint, checked_point};
use macaddr::MacAddr6;
use reqwest::Client;
use serde::Deserialize;
use std::time::Duration;

#[serde_with::serde_as]
#[derive(Deserialize)]
struct Response {
    #[serde_as(as = "serde_with::PickFirst<(_, serde_with::DisplayFromStr)>")]
    errcode: u32,
    lat: Option<String>,
    lon: Option<String>,
    radius: Option<String>,
}

/// Map an explicit unknown BSSID to `None`. Malformed replies and other service
/// errors remain errors so callers can retry instead of caching a miss.
fn parse_response(body: &str) -> anyhow::Result<Option<AccessPoint>> {
    use anyhow::{Context, ensure};

    let response: Response = serde_json::from_str(body)?;
    match response.errcode {
        0 => {}
        10001 => return Ok(None),
        errcode => anyhow::bail!("Cellocation returned error code {errcode}"),
    }

    let lat: f64 = response.lat.context("Missing latitude")?.parse()?;
    let lon: f64 = response.lon.context("Missing longitude")?.parse()?;
    ensure!(
        lat != 0.0 || lon != 0.0,
        "Cellocation returned a placeholder position"
    );
    let radius_m: f64 = response
        .radius
        .context("Missing accuracy radius")?
        .parse()?;

    let point = checked_point(lat, lon).map_err(anyhow::Error::msg)?;

    ensure!(
        radius_m.is_finite() && radius_m > 0.0,
        "Invalid accuracy radius: {radius_m}"
    );

    Ok(Some(AccessPoint { point, radius_m }))
}

/// Request WGS84 coordinates for one BSSID, bounding both wait time and response size.
pub(crate) async fn lookup(
    client: &Client,
    endpoint: &str,
    bssid: MacAddr6,
) -> anyhow::Result<Option<AccessPoint>> {
    let mut mac = bssid.to_string();
    mac.make_ascii_lowercase();

    // Omit the query URL from transport errors because it contains the BSSID.
    let mut response = client
        .get(endpoint)
        .query(&[
            ("mac", mac.as_str()),
            ("coord", "wgs84"),
            ("output", "json"),
        ])
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(reqwest::Error::without_url)?;
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        anyhow::ensure!(
            chunk.len() <= (16 * 1024_usize).saturating_sub(body.len()),
            "Cellocation response too large"
        );
        body.extend_from_slice(&chunk);
    }

    parse_response(std::str::from_utf8(&body)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_successful_response() -> anyhow::Result<()> {
        let body = r#"{"errcode":0,"lat":"31.2304","lon":"121.4737","radius":"100"}"#;
        let access_point =
            parse_response(body)?.ok_or_else(|| anyhow::anyhow!("Expected an access point"))?;

        assert_eq!(access_point.point.x(), 121.4737);
        assert_eq!(access_point.point.y(), 31.2304);
        assert_eq!(access_point.radius_m, 100.0);
        Ok(())
    }

    #[test]
    fn returns_none_for_unknown_access_point() -> anyhow::Result<()> {
        let body = r#"{"errcode":10001}"#;
        assert!(parse_response(body)?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn looks_up_an_access_point() -> anyhow::Result<()> {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/wifi/"))
            .and(query_param("mac", "00:11:22:33:44:ab"))
            .and(query_param("coord", "wgs84"))
            .and(query_param("output", "json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "errcode": 0,
                "lat": "31.2304",
                "lon": "121.4737",
                "radius": "100"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let client = reqwest::Client::builder().no_proxy().build()?;
        let endpoint = format!("{}/wifi/", server.uri());
        let bssid = "00:11:22:33:44:AB".parse()?;

        let access_point = super::lookup(&client, &endpoint, bssid)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Expected an access point"))?;

        assert_eq!(access_point.point.x(), 121.4737);
        Ok(())
    }
}
