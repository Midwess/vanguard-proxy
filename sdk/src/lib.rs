//! The Vanguard SDK: register services, routes, replicas, plugins, and middleware with a
//! Vanguard gateway without writing admin requests, and serve middleware callbacks with
//! Axum layers.
//!
//! An app instance builds one [`AdminClient`] with its replica ID, such as
//! `RAILWAY_REPLICA_ID` or its pod name. The client registers the instance under that ID in
//! every service, names it in the `Vanguard-Replica-Id` header ([`REPLICA_ID_HEADER`]) on
//! every admin request, and removes it from every service with
//! [`AdminClient::deregister`] during graceful shutdown.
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
    Protocol, REPLICA_ID_HEADER, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition,
    RouteDefinition, Service, ServiceDefinition, SigningSecret,
};
pub use directory::{DirectoryOptions, DiscoveryError, ProxyDirectory, ProxyTarget};
pub use gateway::GatewayHttp;
#[cfg(feature = "tonic")]
pub use grpc::GatewayChannel;
