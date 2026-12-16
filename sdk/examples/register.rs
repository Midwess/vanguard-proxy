//! Startup registration: one call per service at every start, with the app's version,
//! the version's complete rules, and this instance's replica. The registration also
//! carries Vanguard's public signing keys: build the verifier from it and install its
//! layer on the routes Vanguard serves.
//!
//! ```sh
//! VANGUARD_ADMIN_URL=http://127.0.0.1:8001 RAILWAY_REPLICA_ID=orders-1 \
//!     cargo run -p vanguard-sdk --example register
//! ```

use serde_json::json;
use std::env;
use vanguard_sdk::{
    AdminClient, GatewayVerifier, Listener, PluginDefinition, Protocol, ReplicaDefinition,
    ReplicaDestination, ReplicaGroupDefinition, ReplicaStatus, RouteDefinition, ServiceRules,
    VerifiedGatewayRequest,
};

/// The rules of this build. Change them only together with the version.
fn rules() -> ServiceRules {
    let default = || {
        vec![ReplicaGroupDefinition {
            name: "default".into(),
            priority: 0,
        }]
    };
    ServiceRules {
        routes: vec![
            // Public: Hero's `is_public = true` lists both listeners.
            RouteDefinition {
                name: "orders".into(),
                path_prefix: Some("/orders".into()),
                listeners: vec![Listener::Proxy, Listener::ProxyTls],
                replica_groups: default(),
                ..RouteDefinition::default()
            },
            // Internal only: a route without listeners gets the cleartext listener.
            RouteDefinition {
                name: "orders-admin".into(),
                path_prefix: Some("/orders/admin".into()),
                priority: 10,
                replica_groups: default(),
                plugins: vec![PluginDefinition::new(
                    "ip-restriction",
                    json!({"allow": ["10.0.0.0/8"]}),
                )],
                ..RouteDefinition::default()
            },
        ],
        plugins: vec![PluginDefinition::new(
            "cors",
            json!({"origins": ["https://app.example"]}),
        )],
        retries: Some(2),
        ..ServiceRules::default()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let admin_url =
        env::var("VANGUARD_ADMIN_URL").unwrap_or_else(|_| "http://127.0.0.1:8001".into());
    let replica_id = env::var("RAILWAY_REPLICA_ID").unwrap_or_else(|_| "orders-example:0".into());
    let admin = AdminClient::new(&admin_url, &replica_id)?;
    let registration = admin
        .register(
            "orders",
            // Written in the app's binary crate, so it is the app's version.
            env!("CARGO_PKG_VERSION"),
            &rules(),
            &ReplicaDefinition {
                destination: ReplicaDestination::DetectIp {
                    port: 8080,
                    protocol: Protocol::Http,
                },
                weight: 1,
                groups: vec!["default".into()],
            },
        )
        .await?;
    println!(
        "{:?} at {} (current: {:?})",
        registration.status, registration.version, registration.current_version
    );
    if registration.status != ReplicaStatus::Current {
        // Registered, but not receiving new requests; `register` logged why.
        println!("{}", registration.reason.clone().unwrap_or_default());
    }
    // Only requests Vanguard signed for this replica of this version reach the handlers;
    // the rest get `401`. Health checks belong outside the layer.
    let verifier = GatewayVerifier::new(&admin, &registration)?;
    let _app: axum::Router = axum::Router::new()
        .route("/orders", axum::routing::get(orders))
        .layer(verifier.layer())
        .route("/healthz", axum::routing::get(|| async { "ok" }));
    Ok(())
}

/// Reads the verified signature: the route, the client, and Vanguard's request ID for
/// joining logs. Trust `x-user-id` only if middleware set it.
async fn orders(
    axum::Extension(verified): axum::Extension<VerifiedGatewayRequest>,
    headers: axum::http::HeaderMap,
) -> String {
    let user = headers
        .get("x-user-id")
        .filter(|_| verified.is_signed_header(&axum::http::HeaderName::from_static("x-user-id")))
        .and_then(|value| value.to_str().ok())
        .unwrap_or("anonymous");
    format!(
        "route {:?} for {} (request {}) as {user}",
        verified.route(),
        verified.client_ip,
        verified.request_id
    )
}
