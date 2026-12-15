//! The Vanguard SDK: register services, routes, replicas, plugins, and middleware with a
//! Vanguard gateway without writing admin requests, and serve middleware callbacks with
//! Axum layers.
//!
//! `HERO.md` in this crate maps every `GatewayService` and `GatewayRoute` field Hero uses
//! to a Vanguard registration.

pub mod admin;
pub mod directory;
pub mod gateway;
#[cfg(feature = "tonic")]
pub mod grpc;
pub mod middleware;

pub use admin::{
    AdminClient, Error, Listener, MiddlewareBinding, MiddlewareDefinition, PluginDefinition,
    Protocol, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, RouteDefinition,
    Service, ServiceDefinition, SigningSecret,
};
pub use directory::{DirectoryOptions, DiscoveryError, ProxyDirectory, ProxyTarget};
pub use gateway::GatewayHttp;
#[cfg(feature = "tonic")]
pub use grpc::GatewayChannel;
