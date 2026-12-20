//! Exercise the CLI through the same accepted-socket boundary used by systemd.
use anyhow::{Result, ensure};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    os::fd::OwnedFd,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

fn request(db: &Path, method: &str, path: &str, body: &str) -> Result<(u16, serde_json::Value)> {
    let (mut child, status, payload) = exchange(db, method, path, body, None)?;
    ensure!(child.wait()?.success());
    Ok((status, payload))
}

fn exchange(
    db: &Path,
    method: &str,
    path: &str,
    body: &str,
    endpoint: Option<&str>,
) -> Result<(Child, u16, serde_json::Value)> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(Duration::from_secs(22)))?;
    let (accepted, _) = listener.accept()?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_drageo"));
    command
        .args(["serve", "--cache"])
        .arg(db)
        .env_remove("DRAGEO_ENDPOINT")
        .stdin(Stdio::from(OwnedFd::from(accepted)));
    if let Some(endpoint) = endpoint {
        command.args(["--endpoint", endpoint]);
    }
    let child = command.spawn()?;
    write!(
        client,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    client.read_to_string(&mut response)?;
    let (header, payload) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow::anyhow!("Missing header"))?;
    let status = header
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("Missing status"))?
        .parse()?;
    Ok((child, status, serde_json::from_str(payload)?))
}

#[test]
fn systemd_stream_serves_both_api_versions_from_imported_cache() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("cache.db");
    let file = dir.path().join("legacy.json");
    std::fs::write(
        &file,
        r#"{"aa:bb:cc:dd:ee:01":{"hit":true,"lat":30.0,"lon":120.0,"radius":95,"ts":"2025-01-01T00:00:00Z"},"aa:bb:cc:dd:ee:02":{"hit":true,"lat":30.001,"lon":120.001,"radius":80,"ts":"2025-01-01T00:00:00Z"},"aa:bb:cc:dd:ee:03":{"hit":true,"lat":31.0,"lon":120.0,"radius":95,"ts":"2025-01-01T00:00:00Z"},"aa:bb:cc:dd:ee:04":{"hit":true,"lat":31.001,"lon":120.001,"radius":80,"ts":"2025-01-01T00:00:00Z"}}"#,
    )?;
    for _ in 0..2 {
        ensure!(
            Command::new(env!("CARGO_BIN_EXE_drageo"))
                .arg("import-go-cache")
                .arg(&file)
                .arg("--cache")
                .arg(&db)
                .status()?
                .success()
        );
    }
    let body = r#"{"wifiAccessPoints":[{"macAddress":"AA-BB-CC-DD-EE-01","signalStrength":-63},{"macAddress":"aa:bb:cc:dd:ee:02"},{"macAddress":"aa:bb:cc:dd:ee:03","signalStrength":-90},{"macAddress":"aa:bb:cc:dd:ee:04","signalStrength":-88}]}"#;
    for path in ["/v1/geolocate", "/v2/geolocate?key=geoclue"] {
        let (code, fix) = request(&db, "POST", path, body)?;
        assert_eq!(code, 200);
        assert!(
            fix.pointer("/location/lat")
                .and_then(serde_json::Value::as_f64)
                .is_some_and(|lat| (30.0..30.001).contains(&lat))
        );
        assert!(
            fix.get("accuracy")
                .and_then(serde_json::Value::as_f64)
                .is_some_and(|m| m >= 95.0)
        );
    }
    assert_eq!(
        request(&db, "GET", "/", "")?
            .1
            .get("hits")
            .and_then(serde_json::Value::as_i64),
        Some(4)
    );
    assert_eq!(request(&db, "POST", "/v1/geolocate", "{")?.0, 400);
    assert_eq!(request(&db, "POST", "/v1/geolocate", "{}")?.0, 404);
    Ok(())
}

#[test]
fn distinguishes_cache_and_upstream_failures_from_a_miss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let body = r#"{"wifiAccessPoints":[{"macAddress":"aa:bb:cc:dd:ee:01"},{"macAddress":"aa:bb:cc:dd:ee:02"}]}"#;
    let invalid_parent = dir.path().join("file");
    std::fs::write(&invalid_parent, "")?;
    let (status, payload) = request(
        &invalid_parent.join("cache.db"),
        "POST",
        "/v1/geolocate",
        body,
    )?;
    assert_eq!(status, 503);
    assert_eq!(
        payload
            .pointer("/error/message")
            .and_then(serde_json::Value::as_str),
        Some("cacheUnavailable")
    );
    let (status, payload) = request(&dir.path().join("cache.db"), "POST", "/v1/geolocate", body)?;
    assert_eq!(status, 502);
    assert_eq!(
        payload
            .pointer("/error/message")
            .and_then(serde_json::Value::as_str),
        Some("upstreamUnavailable")
    );
    Ok(())
}

#[tokio::test]
async fn bridge_rejects_an_existing_runtime() {
    let result = drageo::bridge::serve(Path::new("unused.db"), None);
    assert!(result.is_err_and(|error| error.to_string().contains("outside a Tokio runtime")));
}

#[tokio::test]
async fn serves_a_cache_hit_before_refreshing_and_reuses_the_new_coordinates() -> Result<()> {
    use anyhow::Context;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    let dir = tempfile::tempdir()?;
    let db = dir.path().join("cache.db");
    let legacy = dir.path().join("legacy.json");
    std::fs::write(
        &legacy,
        r#"{"aa:bb:cc:dd:ee:01":{"hit":true,"lat":30,"lon":120,"radius":100,"ts":"2025-01-01T00:00:00Z"},"aa:bb:cc:dd:ee:02":{"hit":true,"lat":30,"lon":120,"radius":100,"ts":"2025-01-01T00:00:00Z"}}"#,
    )?;
    drageo::bridge::import_go_cache(&legacy, &db).await?;
    {
        let database = turso::Builder::new_local(db.to_str().context("Invalid database path")?)
            .build()
            .await?;
        database
            .connect()?
            .execute("UPDATE hotspots SET expires=unixepoch()-1", ())
            .await?;
    }
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(
                    serde_json::json!({"errcode":0,"lat":"31","lon":"120","radius":"100"}),
                )
                .set_delay(Duration::from_secs(2)),
        )
        .expect(2)
        .mount(&server)
        .await;

    let endpoint = server.uri();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let body = r#"{"wifiAccessPoints":[{"macAddress":"aa:bb:cc:dd:ee:01","age":1000},{"macAddress":"aa:bb:cc:dd:ee:02","age":1000}]}"#;
        let (mut child, status, cached) = exchange(&db, "POST", "/v1/geolocate", body, Some(&endpoint))?;
        let exited_before_response = child.try_wait()?.is_some();
        ensure!(child.wait()?.success());
        assert!(!exited_before_response);
        assert_eq!(status, 200);
        assert!((cached.pointer("/location/lat").and_then(serde_json::Value::as_f64).context("Missing cached latitude")? - 30.0).abs() < 1e-8);

        let (status, refreshed) = request(&db, "POST", "/v1/geolocate", body)?;
        assert_eq!(status, 200);
        assert!((refreshed.pointer("/location/lat").and_then(serde_json::Value::as_f64).context("Missing refreshed latitude")? - 31.0).abs() < 1e-8);
        Ok(())
    }).await??;
    server.verify().await;
    Ok(())
}
