//! Startup registration: one call per service at every start, with the app's version,
//! the version's complete rules, and this instance's replica. The registration also
//! carries Vanguard's public signing keys: build the connection hello verifier from it and
//! serve the routes Vanguard reaches with `vanguard_sdk::serve`.
//!
//! ```sh
//! VANGUARD_ADMIN_URL=http://127.0.0.1:8001 RAILWAY_REPLICA_ID=orders-1 \
//!     cargo run -p vanguard-sdk --example register
//! ```

use serde_json::json;
use std::env;
use vanguard_sdk::{
    AdminClient, ConnectionHello, HelloVerifier, Listener, PluginDefinition, Protocol,
    ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, ReplicaStatus, RouteDefinition,
    ServiceRules,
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
                readiness_path: None,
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
    // Only connections Vanguard opened for this replica of this version are served; any
    // other is closed before a request is read. Health checks get their own listener.
    let verifier = HelloVerifier::new(&admin, &registration)?;
    let app = axum::Router::new().route("/orders", axum::routing::get(orders));
    let health = axum::Router::new().route("/healthz", axum::routing::get(|| async { "ok" }));
    let listener = vanguard_sdk::VanguardListener::bind("0.0.0.0:8080", verifier).await?;
    let health_listener = tokio::net::TcpListener::bind("0.0.0.0:8081").await?;
    tokio::spawn(async move { axum::serve(health_listener, health).await });
    vanguard_sdk::serve(listener, app).await;
    Ok(())
}

/// Reads what Vanguard says about the request: the route, the client, and its request ID
/// for joining logs. Vanguard removed any `vanguard-*` header the client sent.
async fn orders(
    axum::Extension(hello): axum::Extension<ConnectionHello>,
    headers: axum::http::HeaderMap,
) -> String {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("-")
            .to_owned()
    };
    format!(
        "{} {}: route {} for {} (request {})",
        hello.service(),
        hello.version(),
        header("vanguard-route"),
        header("vanguard-client-ip"),
        header("vanguard-request-id")
    )
}
