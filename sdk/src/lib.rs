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
//! A service can provide named middleware: it declares each one in its rules
//! ([`NamedMiddleware`]) and serves the callbacks with [`middleware::callback`], mounted at
//! the declared path under `/_vanguard/`. Other services list the names they want, in
//! order, as their middleware chain ([`ServiceRules::middleware`], or a route's own
//! [`RouteDefinition::middleware`]).
//!
//! `HERO.md` in this crate maps every `GatewayService` and `GatewayRoute` field Hero uses
//! to a Vanguard registration.

// The gateway verifier that gateway-signing adds to `middleware::callback` uses ring's
// ed25519; the dependency stays linked until then, now that the HMAC check is gone.
use ring as _;

pub mod admin;
pub mod directory;
pub mod gateway;
#[cfg(feature = "tonic")]
pub mod grpc;
pub mod middleware;

pub use admin::{
    AdminClient, Error, Listener, NamedMiddleware, PluginDefinition, Protocol, REPLICA_ID_HEADER,
    Registration, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, ReplicaStatus,
    RouteDefinition, Service, ServiceRules,
};
pub use directory::{DirectoryOptions, DiscoveryError, ProxyDirectory, ProxyTarget};
pub use gateway::GatewayHttp;
#[cfg(feature = "tonic")]
pub use grpc::GatewayChannel;
