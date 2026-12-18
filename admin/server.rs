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
use std::{io, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;
use vanguard_config::{DatabaseConfig, ManagedTlsConfig};
use vanguard_connection::listener;

const MAX_CONNECTIONS: usize = 32;

/// Identity and listener metadata returned with startup registrations.
#[derive(Clone, Debug, serde::Serialize)]
pub struct GatewayDetails {
    pub id: String,
    pub endpoints: Vec<GatewayEndpoint>,
    pub development: bool,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct GatewayEndpoint {
    pub group: String,
    pub address: String,
    pub tls: bool,
}

/// What this gateway last observed when probing the registered destination.
#[derive(Clone, Debug, serde::Serialize)]
pub struct ReadinessObservation {
    pub ready: bool,
    pub address: Option<SocketAddr>,
    pub reason: Option<&'static str>,
    pub checked_at_ms: u64,
}

pub type ReadinessLookup =
    Rc<dyn Fn(&vanguard_postgres::replicas::ReadinessProbe) -> Option<ReadinessObservation>>;

/// Serves the private admin listener on the caller's Tokio `LocalSet`. Managed TLS
/// maintenance runs alongside when `VANGUARD_TLS_DOMAINS` lists domains; invalid managed
/// TLS settings stop the admin from starting.
pub async fn serve(socket: TcpListener, stop: CancellationToken) -> io::Result<()> {
    serve_with_gateway(
        socket,
        stop,
        GatewayDetails {
            id: vanguard_postgres::new_id(),
            endpoints: Vec::new(),
            development: vanguard_config::development_enabled()?,
        },
        None,
    )
    .await
}

pub async fn serve_with_gateway(
    socket: TcpListener,
    stop: CancellationToken,
    details: GatewayDetails,
    readiness: Option<ReadinessLookup>,
) -> io::Result<()> {
    let database =
        DatabaseConfig::from_env().map_err(|_| io::Error::other("invalid DATABASE_URL"))?;
    let managed =
        ManagedTlsConfig::from_env()?.map(|config| (config, acme::MaintenanceOptions::default()));
    serve_admin(socket, stop, &database, managed, details, readiness).await
}

/// [`serve`] with explicit settings, for tests.
pub async fn serve_with(
    socket: TcpListener,
    stop: CancellationToken,
    database: &DatabaseConfig,
    managed: Option<(ManagedTlsConfig, acme::MaintenanceOptions)>,
) -> io::Result<()> {
    serve_with_details(
        socket,
        stop,
        database,
        managed,
        GatewayDetails {
            id: ulid::Ulid::generate().to_string(),
            endpoints: Vec::new(),
            development: false,
        },
    )
    .await
}

/// Serves admin with the gateway identity and advertised proxy endpoints.
pub async fn serve_with_details(
    socket: TcpListener,
    stop: CancellationToken,
    database: &DatabaseConfig,
    managed: Option<(ManagedTlsConfig, acme::MaintenanceOptions)>,
    details: GatewayDetails,
) -> io::Result<()> {
    serve_admin(socket, stop, database, managed, details, None).await
}

async fn serve_admin(
    socket: TcpListener,
    stop: CancellationToken,
    database: &DatabaseConfig,
    managed: Option<(ManagedTlsConfig, acme::MaintenanceOptions)>,
    details: GatewayDetails,
    readiness: Option<ReadinessLookup>,
) -> io::Result<()> {
    let addr = socket.local_addr()?;
    let shutdown = stop.clone();
    let db = vanguard_postgres::connect_lazy(database)
        .await
        .map_err(|_| io::Error::other("could not configure the admin PostgreSQL pool"))?;
    let maintenance = match managed {
        Some((config, options)) => Some(acme::Maintenance::new(db.clone(), config, options)?),
        None => None,
    };
    let wake = maintenance
        .as_ref()
        .map(|_| controllers::tls::Wake(Arc::new(Notify::new())));
    let maintaining = match (maintenance, &wake) {
        (Some(maintenance), Some(wake)) => Some(tokio::task::spawn_local(
            maintenance.run(Arc::clone(&wake.0), stop.clone()),
        )),
        _ => None,
    };
    let app = App::new()
        .app_data(web::Data::new(controllers::AdminState {
            db,
            development: details.development,
            gateway_details: details,
            readiness,
        }))
        .configure(|config| {
            controllers::configure(config);
            if let Some(wake) = &wake {
                controllers::tls::configure(config, wake.clone());
            }
        })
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

    let budget = listener::ConnectionBudget::new(MAX_CONNECTIONS);
    let served = listener::serve(socket, stop, budget, move |stream, peer| {
        let service = Rc::clone(&service);
        async move {
            if let Err(error) = service.call((stream, Some(peer))).await {
                log::debug!(event = "admin.connection_failed", error:% = error; "admin connection ended with an error");
            }
        }
    })
    .await;
    if let Some(maintaining) = maintaining {
        let _ = maintaining.await;
    }
    served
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
