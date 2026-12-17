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
//! Vanguard signs every request it sends to a service with its gateway key, so a service
//! can refuse anything that did not come through Vanguard after every check passed. Build
//! a [`GatewayVerifier`] from the [`Registration`] and install [`GatewayVerifier::layer`]
//! on the routes Vanguard serves (not on health checks):
//!
//! ```no_run
//! # async fn run(rules: vanguard_sdk::ServiceRules, replica: vanguard_sdk::ReplicaDefinition)
//! #     -> Result<(), vanguard_sdk::Error> {
//! use std::num::NonZeroUsize;
//! use vanguard_sdk::{AdminClient, GatewayVerifier};
//!
//! let admin = AdminClient::new("http://vanguard-admin:8001", "orders-7f9c")?;
//! let registration = admin.register("orders", "1.8.0", &rules, &replica).await?;
//! // Optional: refuse a replayed signature. Size it as peak requests per second times 40.
//! let verifier = GatewayVerifier::new(&admin, &registration)?
//!     .with_replay_cache(NonZeroUsize::new(40 * 2_000).unwrap());
//! let app: axum::Router = axum::Router::new()
//!     // .route("/orders/{id}", get(order))
//!     .layer(verifier.layer());
//! # Ok(()) }
//! ```
//!
//! The layer answers `401` to anything else and gives handlers a
//! [`VerifiedGatewayRequest`]: the route, the client's listener and IP, Vanguard's
//! `request_id` for joining logs, and the headers middleware set. Trust an identity header
//! such as `x-user-id` only when [`VerifiedGatewayRequest::is_signed_header`] holds. See
//! [`signature`] for the format and the clock requirement.
//!
//! A service can provide named middleware: it declares each one in its rules
//! ([`NamedMiddleware`]) and serves the callbacks with [`middleware::callback`], mounted at
//! the declared path under `/_vanguard/`, with the same verifier: every callback is
//! verified, body included, before any layer runs. Other services list the names they
//! want, in order, as their middleware chain ([`ServiceRules::middleware`], or a route's
//! own [`RouteDefinition::middleware`]).
//!
//! ```no_run
//! # fn app(verifier: &vanguard_sdk::GatewayVerifier) -> axum::Router {
//! use vanguard_sdk::middleware::callback;
//!
//! axum::Router::new().nest(
//!     "/_vanguard/middleware/auth",
//!     callback(verifier, tower::ServiceBuilder::new()),
//! )
//! # }
//! ```
//!
//! `HERO.md` in this crate maps every `GatewayService` and `GatewayRoute` field Hero uses
//! to a Vanguard registration.

pub mod admin;
pub mod directory;
pub mod gateway;
#[cfg(feature = "tonic")]
pub mod grpc;
pub mod hello;
mod keys;
pub mod middleware;
pub mod signature;

pub use admin::{
    AdminClient, Error, GatewayPublicKey, Listener, NamedMiddleware, PluginDefinition, Protocol,
    REPLICA_ID_HEADER, Registration, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition,
    ReplicaStatus, RouteDefinition, Service, ServiceRules,
};
pub use directory::{DirectoryOptions, DiscoveryError, ProxyDirectory, ProxyTarget};
pub use gateway::GatewayHttp;
#[cfg(feature = "tonic")]
pub use grpc::GatewayChannel;
pub use hello::{
    ConnectionHello, HELLO_TIMEOUT, HELLO_WINDOW, HelloError, HelloVerifier, serve,
    serve_with_shutdown,
};
#[cfg(feature = "tonic-server")]
pub use hello::{HelloIncoming, HelloStream, incoming};
pub use signature::{
    CLOCK_SKEW, GatewaySignatureLayer, GatewaySignatureService, GatewayVerifier, HopTarget,
    SIGNATURE_HEADER, SIGNATURE_VALIDITY, SignatureError, VerifiedGatewayRequest,
};
