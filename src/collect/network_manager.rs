//! Read Wi-Fi observations over NetworkManager's system D-Bus interfaces.

use crate::model::WifiObservation;
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use rustix::time::{ClockId, clock_gettime};
use std::{collections::HashMap, time::Duration};
use zbus::{Connection, OwnedObjectPath, Variant, proxy};

const MAX_AGE_MS: i64 = 30_000;
const SCAN_WAIT: Duration = Duration::from_secs(10);

#[proxy(
    interface = "org.freedesktop.NetworkManager",
    default_service = "org.freedesktop.NetworkManager",
    default_path = "/org/freedesktop/NetworkManager"
)]
trait Manager {
    fn get_devices(&self) -> zbus::Result<Vec<OwnedObjectPath>>;
}

#[proxy(
    interface = "org.freedesktop.NetworkManager.Device",
    default_service = "org.freedesktop.NetworkManager"
)]
trait Device {
    #[zbus(property)]
    fn device_type(&self) -> zbus::Result<u32>;
}

#[proxy(
    interface = "org.freedesktop.NetworkManager.Device.Wireless",
    default_service = "org.freedesktop.NetworkManager"
)]
trait Wireless {
    #[zbus(property)]
    fn last_scan(&self) -> zbus::Result<i64>;
    fn request_scan(&self, options: HashMap<&str, Variant<'_>>) -> zbus::Result<()>;
    fn get_all_access_points(&self) -> zbus::Result<Vec<OwnedObjectPath>>;
}

#[derive(zbus::DeserializeDict, zbus::Type)]
#[zbus(signature = "a{sv}", rename_all = "PascalCase")]
struct HotspotProperties {
    hw_address: String,
    strength: u8,
    last_seen: i32,
}

/// Read the suspend-aware clock used by NetworkManager for scan timestamps.
fn boot_ms() -> i64 {
    let now = clock_gettime(ClockId::Boottime);
    now.tv_sec
        .saturating_mul(1000)
        .saturating_add(now.tv_nsec / 1_000_000)
}

/// Accept scans up to the age limit, excluding the never-scanned sentinel and future timestamps.
fn fresh(last_ms: i64, now_ms: i64) -> bool {
    last_ms >= 0 && (0..=MAX_AGE_MS).contains(&now_ms.saturating_sub(last_ms))
}

/// Reuse a recent scan or wait for NetworkManager to publish a newer completion timestamp.
async fn refresh(wifi: &WirelessProxy<'_>) -> Result<i64> {
    // Subscribe first so a completion between the property read and the request is observable.
    let mut changes = wifi.receive_last_scan_changed().await;
    let last = wifi.last_scan().await?;
    if fresh(last, boot_ms()) {
        return Ok(last);
    }

    wifi.request_scan(HashMap::new())
        .await
        .context("NetworkManager could not request a Wi-Fi scan")?;
    while let Some(change) = changes.next().await {
        let stamp = change.get().await?;
        if stamp > last && fresh(stamp, boot_ms()) {
            return Ok(stamp);
        }
    }
    anyhow::bail!("NetworkManager stopped reporting scan updates")
}

/// Read a hotspot's properties in one D-Bus call and discard stale sightings.
async fn read_hotspot(
    conn: &Connection,
    path: OwnedObjectPath,
    scan_ms: i64,
) -> Result<Option<WifiObservation>> {
    let reply = conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "GetAll",
            &"org.freedesktop.NetworkManager.AccessPoint",
        )
        .await?;
    let ap: HotspotProperties = reply.body().deserialize()?;
    // LastSeen has second precision, while LastScan has millisecond precision.
    if ap.last_seen < 0 || scan_ms / 1000 - i64::from(ap.last_seen) > MAX_AGE_MS / 1000 {
        return Ok(None);
    }
    Ok(Some(WifiObservation {
        bssid: ap.hw_address.parse()?,
        signal_percent: ap.strength,
    }))
}

/// A listed hotspot can disappear before its properties are read.
fn vanished(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref::<zbus::Error>(), Some(zbus::Error::FDO(e)) if matches!(e.as_ref(), zbus::fdo::Error::UnknownObject(_)))
}

/// Return `None` for non-Wi-Fi devices and a possibly empty batch for Wi-Fi devices.
async fn read_device(
    conn: &Connection,
    path: OwnedObjectPath,
) -> Result<Option<Vec<WifiObservation>>> {
    let device = DeviceProxy::builder(conn)
        .cache_properties(zbus::proxy::CacheProperties::No)
        .path(path.clone())
        .build()
        .await?;
    const NM_DEVICE_TYPE_WIFI: u32 = 2;
    if device.device_type().await? != NM_DEVICE_TYPE_WIFI {
        return Ok(None);
    }

    let wifi = WirelessProxy::builder(conn).path(path).build().await?;
    let scan_ms = tokio::time::timeout(SCAN_WAIT, refresh(&wifi))
        .await
        .context("Wi-Fi scan timed out")??;
    let paths = wifi.get_all_access_points().await?;
    let observations = stream::iter(paths)
        .map(|path| read_hotspot(conn, path, scan_ms))
        .buffer_unordered(4)
        .filter_map(|result| async {
            match result {
                Ok(observation) => observation.map(Ok),
                Err(error) if vanished(&error) => None,
                Err(error) => Some(Err(error)),
            }
        })
        .try_collect()
        .await?;
    Ok(Some(observations))
}

/// Combine successful scans across devices, tolerating a failure on another adapter.
pub(super) async fn read_access_points(conn: &Connection) -> Result<Vec<WifiObservation>> {
    let devices = ManagerProxy::new(conn).await?.get_devices().await?;
    let mut scans = stream::iter(devices)
        .map(|path| read_device(conn, path))
        .buffer_unordered(4);
    let mut found_wifi = false;
    let mut observations = Vec::new();
    let mut error = None;
    while let Some(result) = scans.next().await {
        match result {
            Ok(Some(batch)) => {
                found_wifi = true;
                observations.extend(batch);
            }
            Ok(None) => {}
            Err(e) => error = Some(e),
        }
    }
    if !found_wifi && let Some(e) = error {
        return Err(e);
    }
    ensure!(
        found_wifi,
        "No Wi-Fi device available through NetworkManager"
    );
    Ok(observations)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scan_age_uses_an_inclusive_boundary() {
        assert!(fresh(123, 30_123));
        assert!(!fresh(123, 30_124));
        assert!(!fresh(-1, 100));
        assert!(!fresh(101, 100));
    }
    #[tokio::test]
    #[ignore = "Requires NetworkManager on the system bus"]
    async fn reads_network_manager_access_point() -> Result<()> {
        read_access_points(&Connection::system().await?).await?;
        Ok(())
    }
}
