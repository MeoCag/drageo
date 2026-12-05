use macaddr::MacAddr6;
use serde::Deserialize;
use geo::Point;
use serde_with::{DisplayFromStr, serde_as};

#[serde_as]
#[derive(Debug, Deserialize)]
pub struct WifiObservation {
    #[serde_as(as = "DisplayFromStr")]
    pub bssid: MacAddr6,
    pub signal_dbm: Option<i16>,
}

pub fn checked_point(lat: f64, lon: f64) -> Result<Point<f64>, String> {
    match (lat, lon) {
        (-90.0..=90.0, -180.0..=180.0) => Ok(Point::new(lon, lat)),
        _ => Err(format!("Invalid latitude or longitude: latitude={lat}, longitude={lon}")),
    }
}

pub struct AccessPoint {
    pub point: Point<f64>,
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
