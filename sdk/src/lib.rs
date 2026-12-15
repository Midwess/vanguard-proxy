//! The Vanguard SDK: register services, routes, replicas, plugins, and middleware with a
//! Vanguard gateway without writing admin requests.

pub mod admin;
pub mod middleware;

pub use admin::{
    AdminClient, Error, Listener, MiddlewareBinding, MiddlewareDefinition, PluginDefinition,
    Protocol, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, RouteDefinition,
    Service, ServiceDefinition, SigningSecret,
};
