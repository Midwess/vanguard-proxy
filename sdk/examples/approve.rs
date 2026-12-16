//! A middleware provider that approves every request, as small as the SDK allows.
//!
//! ```sh
//! VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 cargo run --release -p vanguard-sdk --example approve
//! ```
//!
//! It serves the named middleware `approve` at its default path,
//! `/_vanguard/middleware/approve`. Register it with a replica at `VANGUARD_CALLBACK_ADDR`
//! whose rules provide `NamedMiddleware::new("approve", groups)`, and list `approve` in a
//! consumer's middleware chain.

use axum::{
    Router,
    extract::Request,
    middleware::{self, Next},
    response::Response,
};
use std::env;
use tower::ServiceBuilder;
use vanguard_sdk::{NamedMiddleware, ReplicaGroupDefinition, middleware::callback};

async fn approve(request: Request, next: Next) -> Response {
    next.run(request).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = env::var("VANGUARD_CALLBACK_ADDR").unwrap_or_else(|_| "127.0.0.1:19100".into());
    let declared = NamedMiddleware::new(
        "approve",
        vec![ReplicaGroupDefinition {
            name: "default".into(),
            priority: 0,
        }],
    );
    let router = Router::new().nest(
        &declared.path,
        callback(ServiceBuilder::new().layer(middleware::from_fn(approve))),
    );
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, router).await?;
    Ok(())
}
