//! Built-in plugins: compiled configuration per route and the phase handlers that read it.
//!
//! Stored configuration is validated by `vanguard-plugins` and compiled once per routing
//! snapshot. Handlers only read the compiled form, so no request parses JSON.

pub(crate) mod correlation_id;
pub(crate) mod cors;
pub(crate) mod ip_restriction;
pub(crate) mod request_size;
#[cfg(test)]
mod tests;

use serde_json::Value;
use std::{io, sync::Arc};
use vanguard_plugins::PluginConfig;

/// The plugins that apply to one route: its own, or its service's when the route has none.
///
/// A service-level plugin is compiled once and shared by every route of the service.
#[derive(Clone, Default)]
pub struct RoutePlugins {
    correlation_id: Option<Arc<correlation_id::Compiled>>,
    cors: Option<Arc<cors::Compiled>>,
    ip_restriction: Option<Arc<ip_restriction::Compiled>>,
    request_size: Option<Arc<request_size::Compiled>>,
}

impl RoutePlugins {
    /// No plugins; used before a route matches.
    pub const NONE: RoutePlugins = RoutePlugins {
        correlation_id: None,
        cors: None,
        ip_restriction: None,
        request_size: None,
    };

    pub fn correlation_id(&self) -> Option<&correlation_id::Compiled> {
        self.correlation_id.as_deref()
    }

    pub fn cors(&self) -> Option<&cors::Compiled> {
        self.cors.as_deref()
    }

    pub fn ip_restriction(&self) -> Option<&ip_restriction::Compiled> {
        self.ip_restriction.as_deref()
    }

    pub fn request_size(&self) -> Option<&request_size::Compiled> {
        self.request_size.as_deref()
    }

    /// Installs a plugin, replacing any plugin of the same name.
    pub fn set(&mut self, plugin: CompiledPlugin) {
        match plugin {
            CompiledPlugin::CorrelationId(config) => self.correlation_id = Some(config),
            CompiledPlugin::Cors(config) => self.cors = Some(config),
            CompiledPlugin::IpRestriction(config) => self.ip_restriction = Some(config),
            CompiledPlugin::RequestSize(config) => self.request_size = Some(config),
        }
    }
}

/// One plugin's runtime configuration, ready to install on routes.
#[derive(Clone)]
pub enum CompiledPlugin {
    CorrelationId(Arc<correlation_id::Compiled>),
    Cors(Arc<cors::Compiled>),
    IpRestriction(Arc<ip_restriction::Compiled>),
    RequestSize(Arc<request_size::Compiled>),
}

/// Registers per-worker plugin state (counters, generators) in the worker's SEC world.
pub fn install_worker_state(world: &mut sec::World) {
    world.insert_resource(correlation_id::RequestIds::new());
}

/// Validates a stored plugin row and builds its runtime form.
pub fn compile(name: &str, config: &Value) -> io::Result<CompiledPlugin> {
    let config = vanguard_plugins::validate(name, config)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    Ok(match config {
        PluginConfig::CorrelationId(config) => {
            CompiledPlugin::CorrelationId(Arc::new(correlation_id::Compiled::new(config)?))
        }
        PluginConfig::Cors(config) => CompiledPlugin::Cors(Arc::new(cors::Compiled::new(&config)?)),
        PluginConfig::IpRestriction(config) => {
            CompiledPlugin::IpRestriction(Arc::new(ip_restriction::Compiled::new(&config)?))
        }
        PluginConfig::RequestSizeLimiting(config) => {
            CompiledPlugin::RequestSize(Arc::new(request_size::Compiled::new(&config)))
        }
    })
}
