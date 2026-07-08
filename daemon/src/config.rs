//! Daemon configuration (base spec §7.1).
//!
//! These are the deserialization targets for the config file. The struct layout is
//! serialization-format-agnostic; the actual file loader (and the choice of format —
//! see DESIGN.md, the Rust YAML ecosystem is currently unmaintained, TOML is the
//! front-runner) is wired up when the daemon binary is assembled.

use crate::types::ModuleType;
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config file '{path}': {source}")]
    Io { path: String, source: std::io::Error },
    #[error("failed to parse config file '{path}': {source}")]
    Parse { path: String, source: toml::de::Error },
}

/// Load and parse the daemon configuration from a TOML file (base spec §7.1).
pub fn load(path: &str) -> Result<Config, ConfigError> {
    let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io { path: path.to_string(), source })?;
    toml::from_str(&text).map_err(|source| ConfigError::Parse { path: path.to_string(), source })
}

#[derive(Debug, Deserialize)]
pub struct Config {
    pub infrastructure: InfraConfig,
    pub channels: ChannelConfig,
    pub sieve: SieveConfig,
    pub bus: BusConfig,
    pub auth: AuthConfig,
    #[serde(default)]
    pub streams: StreamConfig,
    #[serde(default)]
    pub modules: Vec<ModuleEntry>,
}

/// Streaming limits (base spec §4.1 + DESIGN.md §6). Streams are NOT SIEVE-managed; this is a
/// plain concurrent-count cap. Optional section — defaults apply when omitted.
#[derive(Debug, Deserialize)]
pub struct StreamConfig {
    #[serde(default = "default_stream_capacity")]
    pub max_concurrent: usize,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self { max_concurrent: default_stream_capacity() }
    }
}

fn default_stream_capacity() -> usize {
    256
}

#[derive(Debug, Deserialize)]
pub struct InfraConfig {
    pub port: u16,
    pub shutdown_timeout: u64,
    pub log_level: String,
    pub heartbeat_interval: u64,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
}

fn default_max_connections() -> usize {
    128
}

#[derive(Debug, Deserialize)]
pub struct ChannelConfig {
    pub channel_0_capacity: usize,
    pub channel_1_capacity: usize,
    pub channel_2_capacity: usize,
}

#[derive(Debug, Deserialize)]
pub struct SieveConfig {
    pub module_capacity: usize,
    pub shm_capacity: usize,
    pub shm_max_size: u64,
}

#[derive(Debug, Deserialize)]
pub struct BusConfig {
    pub queue_capacity: usize,
}

#[derive(Debug, Deserialize)]
pub struct AuthConfig {
    pub enabled: bool,
    #[serde(default)]
    pub tokens: Vec<TokenEntry>,
}

#[derive(Debug, Deserialize)]
pub struct TokenEntry {
    pub name: String,
    pub token: String,
}

/// A module registry entry (metadata only — does NOT trigger a spawn, base spec §7.1).
#[derive(Debug, Deserialize, Clone)]
pub struct ModuleEntry {
    pub name: String,
    pub path: String,
    #[serde(rename = "type")]
    pub module_type: ModuleType,
    #[serde(default)]
    pub config: Value,
}
