//! Estimate a device position from nearby hotspots with known coordinates.

use crate::model::{AccessPoint, WifiObservation};
use geo::{Distance, Haversine, Point};
use serde::Serialize;

#[derive(Clone, Copy)]
pub(crate) struct Anchor {
    pub ap: AccessPoint,
    pub observation: WifiObservation,
}

/// Estimated WGS84 device position and the evidence used to calculate it.
#[derive(Debug, Serialize)]
pub struct Fix {
    /// Latitude in degrees.
    pub latitude: f64,
    /// Longitude in degrees.
    pub longitude: f64,
    /// Radius in meters covering the contributing hotspots and their reported uncertainty.
    pub accuracy_m: f64,
    /// Number of hotspots in the selected cluster.
    pub access_points: usize,
}

const CLUSTER_RADIUS_M: f64 = 800.0;

fn weight(anchor: &Anchor) -> f64 {
    (1.0 + f64::from(anchor.observation.signal_percent)) / anchor.ap.radius_m.max(50.0)
}

/// Use the best-supported neighborhood of distinct hotspots. A fix needs at least two
/// anchors. Compare total weight when counts tie. Distant centers with equal
/// weight and count leave the position ambiguous.
pub(crate) fn estimate(anchors: &[Anchor]) -> Option<(Fix, Vec<&Anchor>)> {
    let neighbors =
        |a: &Anchor, b: &Anchor| Haversine.distance(a.ap.point, b.ap.point) <= CLUSTER_RADIUS_M;
    let mut best = (1, 0.0_f64);
    let mut center = None;
    let mut ambiguous = false;
    for candidate in anchors {
        let score = anchors
            .iter()
            .filter(|a| neighbors(candidate, a))
            .fold((0, 0.0), |(count, total), a| (count + 1, total + weight(a)));
        if score.0 < 2 {
            continue;
        }
        if score > best {
            best = score;
            center = Some(candidate);
            ambiguous = false;
        } else if score == best && center.is_some_and(|other| !neighbors(other, candidate)) {
            ambiguous = true;
        }
    }
    let center = center.filter(|_| !ambiguous)?;
    let cluster = || anchors.iter().filter(move |a| neighbors(center, a));
    // Average unit vectors so a cluster can straddle the antimeridian.
    let (mut x, mut y, mut z) = (0.0, 0.0, 0.0);
    for a in cluster() {
        let weight = weight(a);
        let (slat, clat) = a.ap.point.y().to_radians().sin_cos();
        let (slon, clon) = a.ap.point.x().to_radians().sin_cos();
        x += weight * clat * clon;
        y += weight * clat * slon;
        z += weight * slat;
    }
    let latitude = z.atan2(x.hypot(y)).to_degrees();
    let longitude = y.atan2(x).to_degrees();
    let point = Point::new(longitude, latitude);
    let accuracy_m = cluster()
        .map(|a| Haversine.distance(point, a.ap.point) + a.ap.radius_m)
        .fold(0.0, f64::max);
    let fix = Fix {
        latitude,
        longitude,
        accuracy_m,
        access_points: best.0,
    };
    Some((fix, cluster().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn anchor(lon: f64) -> Anchor {
        Anchor {
            ap: AccessPoint {
                point: Point::new(lon, 0.0),
                radius_m: 100.0,
            },
            observation: WifiObservation {
                bssid: macaddr::MacAddr6::new(0, 0, 0, 0, 0, 0),
                signal_percent: 70,
            },
        }
    }
    #[test]
    fn rejects_isolated_and_ambiguous_anchors() {
        assert!(estimate(&[anchor(0.0)]).is_none());
        assert!(estimate(&[anchor(0.0), anchor(20.0)]).is_none());
        assert!(estimate(&[anchor(0.0), anchor(0.001), anchor(20.0), anchor(20.001)]).is_none());
    }
    #[test]
    fn rejects_outlier_and_handles_dateline() -> anyhow::Result<()> {
        let anchors = [anchor(179.999), anchor(-179.999), anchor(20.0)];
        let (fix, _) = estimate(&anchors).ok_or_else(|| anyhow::anyhow!("Missing fix"))?;
        assert_eq!(fix.access_points, 2);
        assert!((fix.longitude.abs() - 180.0).abs() < 0.00001);
        assert!((200.0..220.0).contains(&fix.accuracy_m));
        Ok(())
    }
}
