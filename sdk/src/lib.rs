//! The Vanguard SDK: register versioned service rules and replicas with a Vanguard gateway
//! without writing admin requests, accept only Vanguard's connections, and serve middleware
//! callbacks with Axum layers.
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
//! Vanguard opens every connection to a replica with a connection hello: a PROXY protocol
//! v2 preamble signed with its gateway key, naming the replica and the service version the
//! connection is for. A replica serves Vanguard's traffic with [`serve`] and a
//! [`HelloVerifier`] built from its [`Registration`]: a connection without a valid hello
//! is closed before any HTTP, so every request the app sees came through Vanguard after
//! its routing, plugins and middleware. Serve health checks on another listener.
//!
//! ```no_run
//! # async fn run(rules: vanguard_sdk::ServiceRules, replica: vanguard_sdk::ReplicaDefinition)
//! #     -> Result<(), Box<dyn std::error::Error>> {
//! use axum::{Extension, http::HeaderMap, routing::get};
//! use vanguard_sdk::{AdminClient, ConnectionHello, HelloVerifier};
//!
//! let admin = AdminClient::new("http://vanguard-admin:8001", "orders-7f9c")?;
//! let registration = admin.register("orders", "1.8.0", &rules, &replica).await?;
//! let verifier = HelloVerifier::new(&admin, &registration)?;
//! let app = axum::Router::new().route(
//!     "/orders/{id}",
//!     get(|Extension(hello): Extension<ConnectionHello>, headers: HeaderMap| async move {
//!         // Set by Vanguard for this request; a client's own were removed.
//!         let client_ip = headers.get("vanguard-client-ip");
//!         format!("{} {client_ip:?}", hello.version())
//!     }),
//! );
//! let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
//! vanguard_sdk::serve(listener, app, verifier).await;
//! # Ok(()) }
//! ```
//!
//! Vanguard sets these request headers on every forward, after removing any `vanguard-*`
//! header a client sent: `vanguard-client-ip`, `vanguard-request-id` (its `request_id`,
//! for joining logs), `vanguard-route` and `vanguard-listener` (`proxy` or `proxy_tls`).
//! Headers middleware set, such as `x-user-id`, replace the client's values. See [`hello`]
//! for the preamble's format, what it proves, and tonic servers ([`hello::incoming`],
//! feature `tonic-server`).
//!
//! A service can provide named middleware: it declares each one in its rules
//! ([`NamedMiddleware`]) and serves the callbacks with [`middleware::callback`], mounted at
//! the declared path under `/_vanguard/`, in the app it serves with the same verifier. A
//! callback is accepted only on a verified connection and for a middleware its service
//! version provides. Other services list the names they want, in order, as their
//! middleware chain ([`ServiceRules::middleware`], or a route's own
//! [`RouteDefinition::middleware`]).
//!
//! ```no_run
//! # fn app(verifier: &vanguard_sdk::HelloVerifier) -> axum::Router {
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
