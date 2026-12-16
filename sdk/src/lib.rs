//! The Vanguard SDK: register versioned service rules and replicas with a Vanguard gateway
//! without writing admin requests, and serve middleware callbacks with Axum layers.
//!
//! An app instance builds one [`AdminClient`] with its replica ID, such as
//! `RAILWAY_REPLICA_ID` or its pod name. At every start it calls
//! [`AdminClient::register`] once per service it serves, with the service version (normally
//! `env!("CARGO_PKG_VERSION")`), the version's complete [`ServiceRules`], and its replica.
//! Vanguard keeps the rules of each version unchanged once registered and serves the rules
//! of the newest version that has a replica with matching rules; the returned
//! [`Registration`] says whether this replica receives requests. Raise the version whenever
//! the rules change.
//!
//! The client names the instance in the `Vanguard-Replica-Id` header
//! ([`REPLICA_ID_HEADER`]) on every admin request, and removes it from every service with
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
    Protocol, REPLICA_ID_HEADER, Registration, ReplicaDefinition, ReplicaDestination,
    ReplicaGroupDefinition, ReplicaStatus, RouteDefinition, Service, ServiceRules, SigningSecret,
};
pub use directory::{DirectoryOptions, DiscoveryError, ProxyDirectory, ProxyTarget};
pub use gateway::GatewayHttp;
#[cfg(feature = "tonic")]
pub use grpc::GatewayChannel;
