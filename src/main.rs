use std::fs;

use crate::model::WifiObservation;
use crate::collect::deduplicate;

fn main() -> anyhow::Result<()> {
    let json = fs::read_to_string("data/observation.json")?;
    let observations: Vec<WifiObservation> = serde_json::from_str(&json)?;

    let observations_unique = deduplicate(observations);
    println!("Found {} unique access points", observations_unique.len());
    println!("{observations_unique:#?}");

    Ok(())
}
