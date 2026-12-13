//! S2 connection settings. Priority: environment, then
//! ~/.config/parallax/config.toml, then the local S2 Lite.
//!
//! [s2]
//! access_token = "..."
//! basin = "my-lab"

use serde::Deserialize;
use std::path::PathBuf;

use crate::error::Result;

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub s2: S2Config,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct S2Config {
    pub access_token: Option<String>,
    pub basin: Option<String>,
    pub account_endpoint: Option<String>,
    pub basin_endpoint: Option<String>,
}

impl Config {
    pub fn load() -> Result<Self> {
        let mut c: Config = config_path()
            .and_then(|p| std::fs::read_to_string(&p).ok().map(|t| (p, t)))
            .and_then(|(p, t)| match toml::from_str(&t) {
                Ok(c) => Some(c),
                Err(e) => {
                    eprintln!("warning: ignoring {}: {e}", p.display());
                    None
                }
            })
            .unwrap_or_default();
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        if let Some(v) = env("S2_ACCESS_TOKEN") {
            c.s2.access_token = Some(v);
        }
        if let Some(v) = env("PARALLAX_BASIN") {
            c.s2.basin = Some(v);
        }
        if let Some(v) = env("S2_ACCOUNT_ENDPOINT") {
            c.s2.account_endpoint = Some(v);
        }
        if let Some(v) = env("S2_BASIN_ENDPOINT") {
            c.s2.basin_endpoint = Some(v);
        }
        Ok(c)
    }
}

fn config_path() -> Option<PathBuf> {
    let xdg = dirs::home_dir().map(|d| d.join(".config/parallax/config.toml"));
    let platform = dirs::config_dir().map(|d| d.join("parallax/config.toml"));
    [xdg, platform].into_iter().flatten().find(|p| p.exists())
}
