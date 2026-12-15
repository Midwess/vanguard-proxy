//! A middleware service that approves every request, as small as the SDK allows.
//!
//! ```sh
//! VANGUARD_SIGNING_SECRET=<hex> VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 \
//!     cargo run --release -p vanguard-sdk --example approve
//! ```
//!
//! Register `http://<VANGUARD_CALLBACK_ADDR>/` as the service's middleware callback with
//! the same secret.

use axum::{
    extract::Request,
    middleware::{self, Next},
    response::Response,
};
use std::env;
use tower::ServiceBuilder;
use vanguard_sdk::{SigningSecret, middleware::callback};

async fn approve(request: Request, next: Next) -> Response {
    next.run(request).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let secret = SigningSecret::from_hex(env::var("VANGUARD_SIGNING_SECRET")?);
    let addr = env::var("VANGUARD_CALLBACK_ADDR").unwrap_or_else(|_| "127.0.0.1:19100".into());
    let router = callback(
        &secret,
        ServiceBuilder::new().layer(middleware::from_fn(approve)),
    )?;
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, router).await?;
    Ok(())
}
