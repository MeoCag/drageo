//! Default filesystem paths for the command-line client.

use anyhow::{Context, Result};
use std::{
    env,
    path::{Path, PathBuf},
};

/// Use the absolute XDG cache directory, falling back to `$HOME/.cache`.
pub fn default_cache_path() -> Result<PathBuf> {
    let root = env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| {
            env::var_os("HOME")
                .filter(|home| Path::new(home).is_absolute())
                .map(|home| PathBuf::from(home).join(".cache"))
        })
        .context("Set XDG_CACHE_HOME or specify --cache")?;
    Ok(root.join("drageo").join("cache.db"))
}
