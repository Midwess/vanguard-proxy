//! A middleware provider that approves every request, as small as the SDK allows.
//!
//! ```sh
//! VANGUARD_ADMIN_URL=http://127.0.0.1:8001 VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 \
//!     cargo run --release -p vanguard-sdk --example approve
//! ```
//!
//! At startup it registers replica `VANGUARD_REPLICA_ID` (default `approve-example:0`) of
//! service `VANGUARD_SERVICE` (default `approver`) at `http://VANGUARD_CALLBACK_ADDR/`,
//! providing the named middleware listed in `VANGUARD_PROVIDED` (default `approve`), each
//! at its default path `/_vanguard/middleware/{name}`. It builds the connection hello
//! verifier from that registration and serves with it, so only Vanguard's connections for
//! this replica reach the layer. List the names in a consumer's middleware chain.

use axum::{
    Router,
    extract::Request,
    middleware::{self, Next},
    response::Response,
};
use std::env;
use tower::ServiceBuilder;
use vanguard_sdk::{
    AdminClient, HelloVerifier, NamedMiddleware, ReplicaDefinition, ReplicaDestination,
    ReplicaGroupDefinition, ServiceRules, VanguardListener, middleware::callback,
};

async fn approve(request: Request, next: Next) -> Response {
    next.run(request).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let variable = |name: &str, default: &str| env::var(name).unwrap_or_else(|_| default.into());
    let addr = variable("VANGUARD_CALLBACK_ADDR", "127.0.0.1:19100");
    let admin = AdminClient::new(
        &variable("VANGUARD_ADMIN_URL", "http://127.0.0.1:8001"),
        &variable("VANGUARD_REPLICA_ID", "approve-example:0"),
    )?;
    let groups = vec![ReplicaGroupDefinition {
        name: "default".into(),
        priority: 0,
    }];
    let provided: Vec<NamedMiddleware> = variable("VANGUARD_PROVIDED", "approve")
        .split(',')
        .map(|name| NamedMiddleware::new(name.trim(), groups.clone()))
        .collect();
    let rules = ServiceRules {
        provided_middleware: provided.clone(),
        ..ServiceRules::default()
    };
    let replica = ReplicaDefinition {
        destination: ReplicaDestination::url(format!("http://{addr}/")),
        weight: 1,
        groups: vec!["default".into()],
        readiness_path: None,
    };
    let registration = admin
        .register(
            &variable("VANGUARD_SERVICE", "approver"),
            env!("CARGO_PKG_VERSION"),
            &rules,
            &replica,
        )
        .await?;
    let verifier = HelloVerifier::new(&admin, &registration)?;
    let mut router = Router::new();
    for declared in &provided {
        router = router.nest(
            &declared.path,
            callback(
                &verifier,
                ServiceBuilder::new().layer(middleware::from_fn(approve)),
            ),
        );
    }
    let listener = VanguardListener::bind(&addr, verifier).await?;
    vanguard_sdk::serve(listener, router).await;
    Ok(())
}
