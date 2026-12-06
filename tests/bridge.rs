//! Exercise the CLI through the same accepted-socket boundary used by systemd.
use anyhow::{Result, ensure};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    os::fd::OwnedFd,
    path::Path,
    process::{Command, Stdio},
};

fn request(db: &Path, method: &str, path: &str, body: &str) -> Result<(u16, serde_json::Value)> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    let (accepted, _) = listener.accept()?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_drageo"))
        .args(["serve", "--cache"])
        .arg(db)
        .env_remove("DRAGEO_ENDPOINT")
        .stdin(Stdio::from(OwnedFd::from(accepted)))
        .spawn()?;
    write!(
        client,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    client.read_to_string(&mut response)?;
    ensure!(child.wait()?.success());
    let (header, payload) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow::anyhow!("Missing header"))?;
    let status = header
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("Missing status"))?
        .parse()?;
    Ok((status, serde_json::from_str(payload)?))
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
