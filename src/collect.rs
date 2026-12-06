//! Collect and normalize Wi-Fi observations from the local machine.

use crate::model::WifiObservation;
use std::collections::{HashMap, hash_map::Entry};

/// Keep the strongest sighting per BSSID and return the results strongest first.
/// Equal strengths are ordered by BSSID for reproducible lookup priority.
pub fn deduplicate(observations: Vec<WifiObservation>) -> Vec<WifiObservation> {
    let mut observations_unique = HashMap::new();
    for observation in observations {
        match observations_unique.entry(observation.bssid) {
            Entry::Vacant(entry) => {
                entry.insert(observation);
            }
            Entry::Occupied(mut entry) => {
                if observation.signal_percent > entry.get().signal_percent {
                    entry.insert(observation);
                }
            }
        }
    }
    let mut observations: Vec<_> = observations_unique.into_values().collect();
    observations.sort_unstable_by_key(|o| (std::cmp::Reverse(o.signal_percent), o.bssid));
    observations
}

mod network_manager;

/// Collect recent sightings across NetworkManager Wi-Fi devices on the system bus.
pub async fn read_wifi_observations() -> anyhow::Result<Vec<WifiObservation>> {
    let connection = zbus::Connection::system().await?;
    let observations = network_manager::read_access_points(&connection).await?;
    Ok(deduplicate(observations))
}
