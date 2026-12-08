//! Wi-Fi observations and geographic coordinates shared by collection and lookup.

use geo::Point;
use macaddr::MacAddr6;
use serde::Deserialize;
use serde_with::{DisplayFromStr, serde_as};

/// A single sighting of a Wi-Fi access point.
#[serde_as]
#[derive(Clone, Copy, Debug, Deserialize)]
pub struct WifiObservation {
    /// MAC address identifying the observed access point.
    #[serde_as(as = "DisplayFromStr")]
    pub bssid: MacAddr6,
    /// Signal quality reported by NetworkManager on a 0–100 scale.
    pub signal_percent: u8,
}

/// Validate WGS84 latitude and longitude in degrees and store longitude as x.
pub fn checked_point(lat: f64, lon: f64) -> Result<Point<f64>, String> {
    match (lat, lon) {
        (-90.0..=90.0, -180.0..=180.0) => Ok(Point::new(lon, lat)),
        _ => Err(format!(
            "Invalid latitude or longitude: latitude={lat}, longitude={lon}"
        )),
    }
}

/// A hotspot location reported by the upstream provider.
#[derive(Clone, Copy, Debug)]
pub struct AccessPoint {
    /// WGS84 longitude (x) and latitude (y), in degrees.
    pub point: Point<f64>,
    /// Provider-reported accuracy radius in meters.
    pub radius_m: f64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_checked_point() {
        assert!(checked_point(0.0, 0.0).is_ok());
        assert!(checked_point(90.0, 180.0).is_ok());
        assert!(checked_point(-90.0, -180.0).is_ok());
        assert!(checked_point(91.0, 0.0).is_err());
        assert!(checked_point(0.0, 181.0).is_err());
        assert!(checked_point(f64::NAN, 120.0).is_err());
    }
}
