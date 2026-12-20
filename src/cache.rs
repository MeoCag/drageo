//! Persistent Turso storage for hotspot lookup results and upstream request quotas.

use crate::model::{AccessPoint, WifiObservation, checked_point};
use anyhow::{Context, Result, ensure};
use macaddr::MacAddr6;
use std::{
    collections::HashMap,
    fs::{DirBuilder, File},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    time::Duration,
};
use turso::{Builder, Connection};

const DAY: i64 = 86_400;
const POSITIVE_TTL: i64 = 30 * DAY;
const NEGATIVE_TTL: i64 = 7 * DAY;
const REFRESH_AHEAD: i64 = 3 * DAY;
const POSITIVE_GRACE: i64 = 7 * DAY;

pub(crate) enum Hotspot {
    Known {
        ap: AccessPoint,
        expired: bool,
        refresh_due: bool,
    },
    Unknown,
}

impl Hotspot {
    pub(crate) fn refresh_due(&self) -> bool {
        matches!(
            self,
            Self::Known {
                refresh_due: true,
                ..
            }
        )
    }
}

async fn lock_file(path: &Path, wait: bool) -> Result<Option<File>> {
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
    loop {
        match lock.try_lock() {
            Ok(()) => return Ok(Some(lock)),
            Err(std::fs::TryLockError::WouldBlock) if !wait => return Ok(None),
            Err(std::fs::TryLockError::WouldBlock) => {
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "Cache is busy: {}",
                    path.display()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
    }
}

/// Coalesce upstream work across socket-activated processes without blocking database reads.
pub(crate) async fn lock_upstream(path: &Path, wait: bool) -> Result<Option<File>> {
    lock_file(&path.with_added_extension("upstream.lock"), wait).await
}

pub(crate) struct Cache {
    conn: Connection,
    // Fields drop in declaration order. Release ownership after closing the connection.
    _lock: File,
}

impl Cache {
    /// Acquire exclusive ownership before opening the database.
    pub async fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
        }
        let lock = lock_file(&path.with_added_extension("lock"), true)
            .await?
            .context("Could not acquire database lock")?;

        let db = Builder::new_local(path.to_str().context("Cache path must be valid UTF-8")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS hotspots (
                mac TEXT PRIMARY KEY, lat REAL, lon REAL, radius REAL, expires INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS hotspot_expiry ON hotspots(expires);
            CREATE TABLE IF NOT EXISTS requests (sent INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS request_time ON requests(sent);
        ",
        )
        .await?;
        Ok(Self { conn, _lock: lock })
    }

    /// Count live cache entries, positive hits, and attempts in the rolling daily window.
    pub(crate) async fn stats(&self) -> Result<(i64, i64, i64)> {
        let mut rows = self
            .conn
            .query(
                "SELECT count(*), count(lat),
            (SELECT count(*) FROM requests WHERE sent > unixepoch()-86400)
            FROM hotspots WHERE expires > unixepoch()",
                (),
            )
            .await?;
        let row = rows.next().await?.context("Missing cache statistics")?;
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    }

    /// Import a Go cache atomically, preserving live Rust records and negative-entry ages.
    pub(crate) async fn import(&mut self, file: &Path) -> Result<u64> {
        #[derive(serde::Deserialize)]
        struct Entry {
            hit: bool,
            lat: Option<f64>,
            lon: Option<f64>,
            radius: Option<f64>,
            ts: String,
        }
        let entries: HashMap<String, Entry> =
            serde_json::from_reader(std::io::BufReader::new(File::open(file)?))?;
        let tx = self.conn.transaction().await?;
        let mut imported = 0;
        for (mac, e) in entries {
            let Ok(mac) = mac.parse::<MacAddr6>() else {
                continue;
            };
            let coordinates = if e.hit {
                let (Some(lat), Some(lon), Some(radius)) = (e.lat, e.lon, e.radius) else {
                    continue;
                };
                if checked_point(lat, lon).is_err() || !radius.is_finite() || radius <= 0.0 {
                    continue;
                }
                (Some(lat), Some(lon), Some(radius))
            } else {
                (None, None, None)
            };
            imported += tx.execute("INSERT INTO hotspots(mac,lat,lon,radius,expires)
                SELECT ?1,?2,?3,?4,CASE WHEN ?2 IS NULL THEN unixepoch(?5)+?6 ELSE unixepoch()+?7 END
                WHERE ?2 IS NOT NULL OR unixepoch(?5)+?6 > unixepoch()
                ON CONFLICT(mac) DO UPDATE SET lat=excluded.lat,lon=excluded.lon,radius=excluded.radius,
                expires=excluded.expires WHERE hotspots.expires <= unixepoch()",
                (mac.to_string(), coordinates.0, coordinates.1, coordinates.2, e.ts, NEGATIVE_TTL, POSITIVE_TTL)).await?;
        }
        tx.commit().await?;
        Ok(imported)
    }

    /// Return live records and positive records still within their grace period.
    pub async fn lookup(
        &self,
        observations: &[WifiObservation],
    ) -> Result<HashMap<MacAddr6, Hotspot>> {
        let mut records = HashMap::new();
        // Chunking also keeps each statement below the database's parameter limit.
        for chunk in observations.chunks(128) {
            let keys: Vec<_> = chunk.iter().map(|obs| obs.bssid.to_string()).collect();
            let placeholders = std::iter::repeat_n("?", keys.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT mac, lat, lon, radius, expires - unixepoch() FROM hotspots
                WHERE (expires > unixepoch() OR (lat IS NOT NULL AND expires > unixepoch() - {POSITIVE_GRACE}))
                AND mac IN ({placeholders})"
            );
            let mut rows = self.conn.query(sql, keys).await?;
            while let Some(row) = rows.next().await? {
                let mac = row.get::<String>(0)?.parse()?;
                let point = match (
                    row.get::<Option<f64>>(1)?,
                    row.get::<Option<f64>>(2)?,
                    row.get::<Option<f64>>(3)?,
                ) {
                    (Some(lat), Some(lon), Some(radius_m))
                        if radius_m.is_finite() && radius_m > 0.0 =>
                    {
                        let remaining: i64 = row.get(4)?;
                        Hotspot::Known {
                            ap: AccessPoint {
                                point: checked_point(lat, lon).map_err(anyhow::Error::msg)?,
                                radius_m,
                            },
                            expired: remaining <= 0,
                            refresh_due: remaining <= REFRESH_AHEAD,
                        }
                    }
                    (None, None, None) => Hotspot::Unknown,
                    _ => anyhow::bail!("Invalid cached hotspot"),
                };
                records.insert(mac, point);
            }
        }
        Ok(records)
    }

    /// Cache coordinates or an explicit upstream miss, each with its own expiration time.
    pub async fn store(&self, mac: MacAddr6, ap: Option<AccessPoint>) -> Result<()> {
        let ttl = if ap.is_some() {
            POSITIVE_TTL
        } else {
            NEGATIVE_TTL
        };
        self.conn
            .execute(
                "INSERT INTO hotspots(mac, lat, lon, radius, expires)
            VALUES (?, ?, ?, ?, unixepoch() + ?) ON CONFLICT(mac) DO UPDATE SET
            lat=excluded.lat, lon=excluded.lon, radius=excluded.radius, expires=excluded.expires",
                (
                    mac.to_string(),
                    ap.map(|a| a.point.y()),
                    ap.map(|a| a.point.x()),
                    ap.map(|a| a.radius_m),
                    ttl,
                ),
            )
            .await?;
        Ok(())
    }

    /// Remove expired hotspots and reservations outside both rolling quota windows.
    pub async fn prune(&self) -> Result<()> {
        self.conn
            .execute("DELETE FROM requests WHERE sent <= unixepoch() - 86400", ())
            .await?;
        self.conn
            .execute(
                "DELETE FROM hotspots WHERE expires <= unixepoch() - CASE WHEN lat IS NULL THEN 0 ELSE ? END",
                (POSITIVE_GRACE,),
            )
            .await?;
        Ok(())
    }

    /// Charge one attempt against both windows. Return `false` if either limit is reached.
    pub async fn reserve_request(&self) -> Result<bool> {
        // One auto-committed statement reserves a request before network I/O.
        let taken = self
            .conn
            .execute(
                "INSERT INTO requests(sent)
            SELECT unixepoch() WHERE
              (SELECT count(*) FROM requests WHERE sent > unixepoch() - 300) < 300 AND
              (SELECT count(*) FROM requests WHERE sent > unixepoch() - 86400) < 1000",
                (),
            )
            .await?;
        Ok(taken == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn quota_survives_reopen_and_obeys_both_windows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cache.db");
        let cache = Cache::open(&path).await?;
        cache
            .conn
            .execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<299)
            INSERT INTO requests SELECT unixepoch() FROM n",
                (),
            )
            .await?;
        assert!(cache.reserve_request().await?);
        drop(cache);
        let cache = Cache::open(&path).await?;
        assert!(!cache.reserve_request().await?);
        cache
            .conn
            .execute("UPDATE requests SET sent = unixepoch() - 301", ())
            .await?;
        assert!(cache.reserve_request().await?);
        cache
            .conn
            .execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<699)
            INSERT INTO requests SELECT unixepoch()-301 FROM n",
                (),
            )
            .await?;
        assert!(!cache.reserve_request().await?);
        cache
            .conn
            .execute("UPDATE requests SET sent=unixepoch()-86400", ())
            .await?;
        assert!(cache.reserve_request().await?);
        Ok(())
    }

    #[tokio::test]
    async fn negative_record_expires_and_can_be_replaced() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = Cache::open(&dir.path().join("cache.db")).await?;
        let mac = "00:01:02:03:04:05".parse()?;
        let obs = [WifiObservation {
            bssid: mac,
            signal_percent: 65,
        }];
        cache.store(mac, None).await?;
        assert!(matches!(
            cache.lookup(&obs).await?.get(&mac),
            Some(Hotspot::Unknown)
        ));
        cache
            .conn
            .execute("UPDATE hotspots SET expires=unixepoch()", ())
            .await?;
        assert!(cache.lookup(&obs).await?.is_empty());
        let point = checked_point(30.0, 120.0).map_err(anyhow::Error::msg)?;
        cache
            .store(
                mac,
                Some(AccessPoint {
                    point,
                    radius_m: 100.0,
                }),
            )
            .await?;
        assert!(matches!(
            cache.lookup(&obs).await?.get(&mac),
            Some(Hotspot::Known { expired: false, .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn grace_requires_current_corroboration_and_survives_pruning() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cache.db");
        let observations = ["00:00:00:00:00:01", "00:00:00:00:00:02"]
            .into_iter()
            .map(|mac| {
                Ok(WifiObservation {
                    bssid: mac.parse()?,
                    signal_percent: 90,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let cache = Cache::open(&path).await?;
        for observation in &observations {
            let point = checked_point(30.0, 120.0).map_err(anyhow::Error::msg)?;
            cache
                .store(
                    observation.bssid,
                    Some(AccessPoint {
                        point,
                        radius_m: 100.0,
                    }),
                )
                .await?;
        }
        cache
            .conn
            .execute(
                "UPDATE hotspots SET expires=unixepoch()+? WHERE mac=?",
                (DAY, "00:00:00:00:00:01"),
            )
            .await?;
        drop(cache);
        let (_, due) = crate::locate::resolve(observations.clone(), &path, None, true).await?;
        assert_eq!(
            due.iter()
                .map(|obs| obs.bssid.to_string())
                .collect::<Vec<_>>(),
            ["00:00:00:00:00:01"]
        );

        let cache = Cache::open(&path).await?;
        cache
            .conn
            .execute("UPDATE hotspots SET expires=unixepoch()-1", ())
            .await?;
        cache.prune().await?;
        drop(cache);

        // A running upstream lookup does not prevent an HTTP cache hit.
        let _in_flight = lock_upstream(&path, true)
            .await?
            .context("Missing upstream lock")?;
        assert!(lock_upstream(&path, false).await?.is_none());
        let (fix, due) = crate::locate::resolve(observations.clone(), &path, None, true).await?;
        assert_eq!(fix.access_points, 2);
        assert_eq!(due.len(), 2);
        assert!(
            crate::locate::resolve(
                observations.iter().copied().take(1).collect(),
                &path,
                None,
                true
            )
            .await
            .is_err()
        );
        assert!(
            crate::locate::locate(observations.clone(), &path, None)
                .await
                .is_err()
        );

        let cache = Cache::open(&path).await?;
        cache
            .conn
            .execute(
                "UPDATE hotspots SET expires=unixepoch()-?",
                (POSITIVE_GRACE,),
            )
            .await?;
        assert!(cache.lookup(&observations).await?.is_empty());
        cache.prune().await?;
        let mut rows = cache
            .conn
            .query("SELECT count(*) FROM hotspots", ())
            .await?;
        assert_eq!(
            rows.next().await?.context("Missing count")?.get::<i64>(0)?,
            0
        );
        Ok(())
    }
}
