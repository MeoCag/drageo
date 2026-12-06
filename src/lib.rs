//! Estimate a Linux device's position from nearby Wi-Fi access points.
//!
//! Collect observations with [`collect::read_wifi_observations`], then pass them
//! to [`locate::locate`] to resolve hotspot coordinates and estimate a position.

pub mod bridge;
mod cache;
pub mod collect;
pub mod config;
mod estimate;
pub mod locate;
pub mod model;
mod providers;
