//! Actix Web admin service driven by the gateway's local runtime.

pub mod acme;
mod controllers;

use actix_http::HttpService;
use actix_service::{IntoServiceFactory, Service, ServiceFactory, ServiceFactoryExt, map_config};
use actix_web::{
    App, HttpResponse,
    dev::{AppConfig, ServiceResponse},
    http::{StatusCode, header},
    middleware::{ErrorHandlerResponse, ErrorHandlers},
    web,
};
use std::{io, rc::Rc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use vanguard_config::DatabaseConfig;
use vanguard_connection::listener;

const MAX_CONNECTIONS: usize = 32;

/// Serves the private admin listener on the caller's Tokio `LocalSet`.
pub async fn serve(socket: TcpListener, stop: CancellationToken) -> io::Result<()> {
    let addr = socket.local_addr()?;
    let shutdown = stop.clone();
    let config =
        DatabaseConfig::from_env().map_err(|_| io::Error::other("invalid DATABASE_URL"))?;
    let db = vanguard_postgres::connect_lazy(&config)
        .await
        .map_err(|_| io::Error::other("could not configure the admin PostgreSQL pool"))?;
    let app = App::new()
        .app_data(web::Data::new(controllers::AdminState::new(db)))
        .configure(controllers::configure)
        .service(web::resource("/healthz").route(web::get().to(health)))
        .wrap(ErrorHandlers::new().handler(StatusCode::METHOD_NOT_ALLOWED, method_not_allowed))
        .default_service(web::to(|| async {
            HttpResponse::NotFound().json(serde_json::json!({"message": "not found"}))
        }))
        .into_factory()
        .map_err(|error| error.error_response());
    // Initialize the Actix app directly; HttpServer would start its own workers.
    let service = HttpService::build()
        .local_addr(addr)
        .client_request_timeout(Duration::from_secs(5))
        .graceful_shutdown_signal(move || shutdown.clone().cancelled_owned())
        .h1(map_config(app, |()| AppConfig::default()))
        .new_service(())
        .await
        .map_err(|_| io::Error::other("could not initialize the admin service"))?;
    let service = Rc::new(service);

    listener::serve(socket, stop, MAX_CONNECTIONS, move |stream, peer| {
        let service = Rc::clone(&service);
        async move {
            if let Err(error) = service.call((stream, Some(peer))).await {
                log::debug!(event = "admin.connection_failed", error:% = error; "admin connection ended with an error");
            }
        }
    })
    .await
}

fn method_not_allowed<B>(
    response: ServiceResponse<B>,
) -> actix_web::Result<ErrorHandlerResponse<B>> {
    let (request, original) = response.into_parts();
    let mut response = HttpResponse::MethodNotAllowed();
    if let Some(allowed) = original.headers().get(header::ALLOW) {
        response.insert_header((header::ALLOW, allowed.clone()));
    }
    let response = response.json(serde_json::json!({"message": "method not allowed"}));
    Ok(ErrorHandlerResponse::Response(
        ServiceResponse::new(request, response).map_into_right_body(),
    ))
}

async fn health() -> HttpResponse {
    log::debug!(event = "admin.health", status = 200; "admin health check");
    HttpResponse::Ok()
        .content_type("application/json")
        .body(r#"{"status":"ok"}"#)
}
