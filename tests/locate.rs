use anyhow::Result;
use drageo::{locate::locate, model::WifiObservation};
use std::time::Duration;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path, query_param},
};

fn observations() -> Result<Vec<WifiObservation>> {
    ["00:00:00:00:00:01", "00:00:00:00:00:02"]
        .into_iter()
        .map(|s| {
            Ok(WifiObservation {
                bssid: s.parse()?,
                signal_percent: 90,
            })
        })
        .collect()
}

fn success() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "errcode": 0, "lat": "31.2304", "lon": "121.4737", "radius": "120"
    }))
}

#[tokio::test]
async fn cold_cache_then_offline_fix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("cache.db");
    let server = MockServer::start().await;
    let endpoint = format!("{}/wifi/", server.uri()).parse()?;
    Mock::given(method("GET"))
        .and(path("/wifi/"))
        .respond_with(success())
        .expect(2)
        .mount(&server)
        .await;
    let cold = locate(observations()?, &db, Some(&endpoint)).await?;
    drop(server);
    let warm = locate(observations()?, &db, None).await?;
    assert_eq!(cold.access_points, 2);
    assert_eq!(warm.longitude, cold.longitude);
    assert!((warm.latitude - 31.2304).abs() < 1e-8);
    Ok(())
}

#[tokio::test]
async fn timeout_is_retryable_and_unknown_is_cached() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("cache.db");
    let server = MockServer::start().await;
    let endpoint = format!("{}/wifi/", server.uri()).parse()?;
    Mock::given(query_param("mac", "00:00:00:00:00:01"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"errcode":10001})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(query_param("mac", "00:00:00:00:00:02"))
        .respond_with(success().set_delay(Duration::from_secs(4)))
        .expect(1)
        .mount(&server)
        .await;
    let first = locate(observations()?, &db, Some(&endpoint)).await;
    assert!(first.is_err_and(|e| e.to_string().contains("deadline exceeded")));
    server.verify().await;
    server.reset().await;
    Mock::given(query_param("mac", "00:00:00:00:00:02"))
        .respond_with(success())
        .expect(1)
        .mount(&server)
        .await;
    let second = locate(observations()?, &db, Some(&endpoint)).await;
    assert!(second.is_err_and(|e| e.to_string().contains("Insufficient corroborating")));
    assert_eq!(
        server.received_requests().await.unwrap_or_default().len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn simultaneous_locates_share_a_persistent_result() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("cache.db");
    let server = MockServer::start().await;
    let endpoint = format!("{}/wifi/", server.uri()).parse()?;
    Mock::given(method("GET"))
        .respond_with(success().set_delay(Duration::from_millis(100)))
        .expect(2)
        .mount(&server)
        .await;
    let (first, second) = tokio::try_join!(
        locate(observations()?, &db, Some(&endpoint)),
        locate(observations()?, &db, Some(&endpoint))
    )?;
    assert_eq!(first.longitude, second.longitude);
    Ok(())
}
