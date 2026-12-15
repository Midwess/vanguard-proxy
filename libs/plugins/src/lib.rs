//! Configuration schemas for Vanguard's built-in plugins.
//!
//! The admin API validates plugin configuration with [`validate`] before storing it, and
//! the proxy reads stored configuration through the same function when it compiles a
//! routing snapshot, so both always accept exactly the same input. Stored configuration
//! is normalized: every default is written out, which is what [`PluginConfig::to_json`]
//! returns.

pub mod correlation_id;
pub mod cors;
pub mod ip_restriction;
pub mod rate_limiting;
pub mod request_size_limiting;
pub mod request_transformer;
pub mod response_transformer;

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{fmt, str::FromStr};

/// A built-in plugin implemented by this Vanguard build.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PluginName {
    CorrelationId,
    Cors,
    IpRestriction,
    RequestSizeLimiting,
    RateLimiting,
    RequestTransformer,
    ResponseTransformer,
}

impl PluginName {
    /// Every built-in plugin, in the order its handlers run (Kong priority order).
    pub const ALL: &'static [PluginName] = &[
        PluginName::CorrelationId,
        PluginName::Cors,
        PluginName::IpRestriction,
        PluginName::RequestSizeLimiting,
        PluginName::RateLimiting,
        PluginName::RequestTransformer,
        PluginName::ResponseTransformer,
    ];

    /// The Kong-compatible plugin name used in the admin API and storage.
    pub const fn as_str(self) -> &'static str {
        match self {
            PluginName::CorrelationId => "correlation-id",
            PluginName::Cors => "cors",
            PluginName::IpRestriction => "ip-restriction",
            PluginName::RequestSizeLimiting => "request-size-limiting",
            PluginName::RateLimiting => "rate-limiting",
            PluginName::RequestTransformer => "request-transformer",
            PluginName::ResponseTransformer => "response-transformer",
        }
    }
}

impl fmt::Display for PluginName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for PluginName {
    type Err = UnknownPlugin;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        PluginName::ALL
            .iter()
            .copied()
            .find(|plugin| plugin.as_str() == name)
            .ok_or(UnknownPlugin)
    }
}

/// The name does not belong to a built-in plugin of this build.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("unknown plugin")]
pub struct UnknownPlugin;

/// Validated, normalized configuration for one plugin.
#[derive(Clone, Debug, PartialEq)]
pub enum PluginConfig {
    CorrelationId(correlation_id::Config),
    Cors(cors::Config),
    IpRestriction(ip_restriction::Config),
    RequestSizeLimiting(request_size_limiting::Config),
    RateLimiting(rate_limiting::Config),
    /// Boxed: its five operation lists make it over twice the size of any other config.
    RequestTransformer(Box<request_transformer::Config>),
    /// Boxed for the same reason.
    ResponseTransformer(Box<response_transformer::Config>),
}

impl PluginConfig {
    pub fn name(&self) -> PluginName {
        match self {
            PluginConfig::CorrelationId(_) => PluginName::CorrelationId,
            PluginConfig::Cors(_) => PluginName::Cors,
            PluginConfig::IpRestriction(_) => PluginName::IpRestriction,
            PluginConfig::RequestSizeLimiting(_) => PluginName::RequestSizeLimiting,
            PluginConfig::RateLimiting(_) => PluginName::RateLimiting,
            PluginConfig::RequestTransformer(_) => PluginName::RequestTransformer,
            PluginConfig::ResponseTransformer(_) => PluginName::ResponseTransformer,
        }
    }

    /// The configuration with every default written out, as it is stored and returned.
    pub fn to_json(&self) -> Value {
        match self {
            PluginConfig::CorrelationId(config) => to_value(config),
            PluginConfig::Cors(config) => to_value(config),
            PluginConfig::IpRestriction(config) => to_value(config),
            PluginConfig::RequestSizeLimiting(config) => to_value(config),
            PluginConfig::RateLimiting(config) => to_value(config),
            PluginConfig::RequestTransformer(config) => to_value(config),
            PluginConfig::ResponseTransformer(config) => to_value(config),
        }
    }
}

fn to_value(config: &impl Serialize) -> Value {
    serde_json::to_value(config).expect("plugin configuration serializes to JSON")
}

/// Why a plugin configuration was rejected.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("unknown plugin {0:?}")]
    UnknownPlugin(String),
    #[error("invalid {plugin} configuration: {message}")]
    Invalid { plugin: PluginName, message: String },
}

/// Validates `config` for the named plugin and fills in its defaults.
///
/// A missing (`null`) configuration means "all defaults", as in Kong.
pub fn validate(name: &str, config: &Value) -> Result<PluginConfig, ConfigError> {
    let plugin: PluginName = name
        .parse()
        .map_err(|_| ConfigError::UnknownPlugin(name.to_owned()))?;
    let invalid = |message: String| ConfigError::Invalid { plugin, message };
    match plugin {
        PluginName::CorrelationId => {
            let config: correlation_id::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::CorrelationId(config))
        }
        PluginName::Cors => {
            let config: cors::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::Cors(config))
        }
        PluginName::IpRestriction => {
            let config: ip_restriction::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::IpRestriction(config))
        }
        PluginName::RequestSizeLimiting => {
            let config: request_size_limiting::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::RequestSizeLimiting(config))
        }
        PluginName::RateLimiting => {
            let config: rate_limiting::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::RateLimiting(config))
        }
        PluginName::RequestTransformer => {
            let config: request_transformer::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::RequestTransformer(Box::new(config)))
        }
        PluginName::ResponseTransformer => {
            let config: response_transformer::Config = parse(config).map_err(invalid)?;
            config.check().map_err(|m| invalid(m.to_owned()))?;
            Ok(PluginConfig::ResponseTransformer(Box::new(config)))
        }
    }
}

fn parse<T: DeserializeOwned>(config: &Value) -> Result<T, String> {
    let empty = Value::Object(Default::default());
    let config = match config {
        Value::Null => &empty,
        // Derived structs also accept positional arrays; configuration is named fields only.
        Value::Object(_) => config,
        _ => return Err("configuration must be a JSON object".to_owned()),
    };
    T::deserialize(config).map_err(|error| error.to_string())
}
