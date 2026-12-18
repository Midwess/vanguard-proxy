use super::{
    Gateway, ProxyConfig,
    routing::Snapshot,
    upstream::testing::{Speaks, TestUpstream},
};
use http_body_util::{BodyExt, Empty};
use hyper::{Request, StatusCode, Version, body::Bytes, client::conn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    error::Error,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, ThreadId},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use vanguard_postgres::{
    models::{plugins, replica_group_memberships, replica_groups, replicas, routes, services},
    routing::SnapshotRows,
};

struct RequestThreads {
    owner: OnceLock<ThreadId>,
    admin: AtomicBool,
    proxy: AtomicBool,
    /// `request.complete` records emitted on gateway worker threads.
    completions: AtomicUsize,
    /// Of those, the ones whose response came from the upstream, and timed-out ones.
    upstream: AtomicUsize,
    timeouts: AtomicUsize,
    /// Any record, at any level and from any thread, mentioned a credential this test sent.
    leaked: AtomicBool,
}

/// Credential values this test sends; no other test uses the marker.
const SECRET: &str = "vanguard-secret";

/// Whether the record's message or any field value contains `needle`.
fn mentions(record: &log::Record<'_>, needle: &str) -> bool {
    struct Search<'a>(&'a str, bool);
    impl<'kvs> log::kv::VisitSource<'kvs> for Search<'_> {
        fn visit_pair(
            &mut self,
            _: log::kv::Key<'kvs>,
            value: log::kv::Value<'kvs>,
        ) -> Result<(), log::kv::Error> {
            self.1 |= value.to_string().contains(self.0);
            Ok(())
        }
    }
    let mut search = Search(needle, record.args().to_string().contains(needle));
    let _ = record.key_values().visit(&mut search);
    search.1
}

impl log::Log for RequestThreads {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if mentions(record, SECRET) {
            self.leaked.store(true, Ordering::Relaxed);
        }
        let current = thread::current();
        let worker = current
            .name()
            .is_some_and(|name| name.starts_with("vanguard-proxy-"));
        if record.module_path() == Some("vanguard_proxy::pipeline::log") && worker {
            // Other tests run gateways in this process too; count this test's routes only.
            let field = |name: &str| {
                record
                    .key_values()
                    .get(log::kv::Key::from(name))
                    .map(|value| value.to_string())
            };
            // Unmatched requests have no `route` field.
            let route = field("route");
            if route.is_none() || route.as_deref().is_some_and(|r| r.starts_with("orders")) {
                self.completions.fetch_add(1, Ordering::Relaxed);
                match field("outcome").as_deref() {
                    Some("upstream") => self.upstream.fetch_add(1, Ordering::Relaxed),
                    Some("timeout") => self.timeouts.fetch_add(1, Ordering::Relaxed),
                    _ => 0,
                };
            }
            return;
        }
        let observed = match record.module_path() {
            Some("vanguard_admin") => {
                assert_eq!(self.owner.get(), Some(&current.id()));
                &self.admin
            }
            Some("vanguard_proxy::pipeline") => {
                // Other tests in this process drive the pipeline on their own threads.
                if !worker && self.owner.get() != Some(&current.id()) {
                    return;
                }
                assert_eq!(current.name(), Some("vanguard-proxy-0"));
                assert_ne!(self.owner.get(), Some(&current.id()));
                &self.proxy
            }
            _ => return,
        };
        observed.store(true, Ordering::Relaxed);
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn serves_admin_on_supervisor_and_hyper_on_proxy_worker() -> Result<(), Box<dyn Error>> {
    // The test upstreams serve on this thread's `LocalSet`.
    tokio::task::LocalSet::new()
        .run_until(serve_admin_and_proxy())
        .await
}

async fn serve_admin_and_proxy() -> Result<(), Box<dyn Error>> {
    static REQUEST_THREADS: RequestThreads = RequestThreads {
        owner: OnceLock::new(),
        admin: AtomicBool::new(false),
        proxy: AtomicBool::new(false),
        completions: AtomicUsize::new(0),
        upstream: AtomicUsize::new(0),
        timeouts: AtomicUsize::new(0),
        leaked: AtomicBool::new(false),
    };
    REQUEST_THREADS.owner.set(thread::current().id()).unwrap();
    log::set_logger(&REQUEST_THREADS).expect("test logger installs once");
    log::set_max_level(log::LevelFilter::Debug);
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: Some(([127, 0, 0, 1], 0).into()),
        ..ProxyConfig::default()
    };
    let gateway = Gateway::bind(&config).await?;
    let admin = gateway.admin_addr()?.expect("admin configured");
    let proxy = gateway.proxy_addr()?;
    let live = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
    // Holds its response head past the slow service's 100 ms read timeout.
    let slow = TestUpstream::start(Speaks::Http1, Duration::from_millis(400)).await;
    let mut rows = SnapshotRows {
        revision: 1,
        services: vec![services::Model {
            id: "orders".into(),
            name: "orders".into(),
            ..crate::fixtures::service()
        }],
        routes: vec![routes::Model {
            id: "orders-route".into(),
            service_id: "orders".into(),
            name: "orders".into(),
            priority: 0,
            host: None,
            path_prefix: Some("/orders".into()),
            methods: Vec::new(),
            headers: "{}".parse()?,
            caller_group_id: None,
            ..crate::fixtures::route()
        }],
        plugins: vec![
            plugins::Model {
                id: "correlation".into(),
                service_id: "orders".into(),
                route_id: None,
                name: "correlation-id".into(),
                config: serde_json::json!({"echo_downstream": true}),
                enabled: true,
            },
            plugins::Model {
                id: "size".into(),
                service_id: "orders".into(),
                route_id: Some("orders-route".into()),
                name: "request-size-limiting".into(),
                config: serde_json::json!({"allowed_payload_size": 1}),
                enabled: true,
            },
        ],
        networks: Vec::new(),
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    };
    for (name, upstream, read_timeout_ms) in [("live", &live, 60_000), ("slow", &slow, 100)] {
        let service = format!("orders-{name}");
        rows.services.push(services::Model {
            id: service.clone(),
            name: service.clone(),
            read_timeout_ms,
            ..crate::fixtures::service()
        });
        rows.routes.push(routes::Model {
            id: service.clone(),
            service_id: service.clone(),
            name: service.clone(),
            path_prefix: Some(format!("/{name}")),
            ..crate::fixtures::route()
        });
        rows.replica_groups.push(replica_groups::Model {
            id: service.clone(),
            service_id: service.clone(),
            route_id: service.clone(),
            name: "g".into(),
            priority: 0,
        });
        rows.replicas.push(replicas::Model {
            readiness_path: None,
            service_id: service.clone(),
            id: service.clone(),
            ip: None,
            url: format!("http://{}/", upstream.addr),
            weight: 1,
            ..crate::fixtures::replica()
        });
        rows.memberships.push(replica_group_memberships::Model {
            service_id: service.clone(),
            replica_id: service.clone(),
            replica_group_id: service,
        });
    }
    let snapshot = Snapshot::compile(rows)?;
    let (stop, stopped) = tokio::sync::oneshot::channel();

    let probe = async move {
        let (mut client, connection) =
            conn::http1::handshake(TokioIo::new(TcpStream::connect(admin).await?)).await?;
        tokio::spawn(connection);
        let response = client
            .send_request(
                Request::builder()
                    .uri("/healthz")
                    .header("host", "localhost")
                    .body(Empty::<Bytes>::new())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.into_body().collect().await?.to_bytes(),
            r#"{"status":"ok"}"#
        );

        for path in ["/healthz", "/config/revision", "/services"] {
            let response = client
                .send_request(
                    Request::builder()
                        .method("TRACE")
                        .uri(path)
                        .header("host", "localhost")
                        .body(Empty::<Bytes>::new())?,
                )
                .await?;
            assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
            assert!(response.headers()["allow"].to_str()?.contains("GET"));
            assert_eq!(
                response.into_body().collect().await?.to_bytes(),
                r#"{"message":"method not allowed"}"#
            );
        }

        let (mut client, connection) = conn::http2::handshake(
            TokioExecutor::new(),
            TokioIo::new(TcpStream::connect(proxy).await?),
        )
        .await?;
        tokio::spawn(connection);
        let response = client
            .send_request(
                Request::builder()
                    .uri("http://localhost/healthz")
                    .body(Empty::<Bytes>::new())?,
            )
            .await?;
        assert_eq!(response.version(), Version::HTTP_2);
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let response = client
            .send_request(
                Request::builder()
                    .uri("http://localhost/orders")
                    .body(Empty::<Bytes>::new())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key("kong-request-id"));

        // An unmatched request runs no plugins.
        let reply = exchange_raw(proxy, "GET /missing HTTP/1.1\r\nHost: localhost\r\n\r\n").await?;
        assert!(reply.starts_with("HTTP/1.1 404"), "{reply}");
        assert!(
            !reply.to_ascii_lowercase().contains("kong-request-id"),
            "{reply}"
        );

        // The size limit answers from the head alone: the client never sends its 10 MB body.
        let reply = exchange_raw(
            proxy,
            "POST /orders HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10485760\r\n\r\n",
        )
        .await?;
        assert!(reply.starts_with("HTTP/1.1 413"), "{reply}");
        assert!(
            reply.to_ascii_lowercase().contains("kong-request-id"),
            "{reply}"
        );
        assert!(
            reply.ends_with(r#"{"message":"Request size limit exceeded"}"#),
            "{reply}"
        );

        // Through the real listener: an upstream answer and an upstream timeout. Credentials
        // in the query, `Authorization`, and cookies never reach any log record.
        let reply = exchange_raw(
            proxy,
            &format!(
                "GET /live/items?token={SECRET}-query HTTP/1.1\r\nHost: localhost\r\n\
                 Authorization: Bearer {SECRET}-token\r\nCookie: session={SECRET}-cookie\r\n\
                 Connection: close\r\n\r\n"
            ),
        )
        .await?;
        assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        let reply = exchange_raw(
            proxy,
            "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await?;
        assert!(reply.starts_with("HTTP/1.1 504"), "{reply}");
        let reply = exchange_raw(
            proxy,
            &format!(
                "GET /missing?token={SECRET}-query HTTP/1.1\r\nHost: localhost\r\n\
                 Authorization: Bearer {SECRET}-token\r\n\r\n"
            ),
        )
        .await?;
        assert!(reply.starts_with("HTTP/1.1 404"), "{reply}");

        // A client that leaves right after sending its request still gets one completion.
        let mut gone = TcpStream::connect(proxy).await?;
        gone.write_all(b"GET /orders HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        drop(gone);

        // Stopping cancels accepts, so let the departed client's request finish first.
        timeout(Duration::from_secs(2), async {
            while REQUEST_THREADS.completions.load(Ordering::Relaxed) < 8 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| {
            format!(
                "completions stuck at {}",
                REQUEST_THREADS.completions.load(Ordering::Relaxed)
            )
        })?;
        stop.send(()).expect("gateway is running");
        Ok::<(), Box<dyn Error>>(())
    };

    timeout(Duration::from_secs(8), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot, Default::default(), None, async {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await?;
                Ok(())
            },
            probe,
        )
    })
    .await??;

    assert!(REQUEST_THREADS.admin.load(Ordering::Relaxed));
    assert!(REQUEST_THREADS.proxy.load(Ordering::Relaxed));
    // h2: /healthz and /orders; h1: /missing, the oversized POST, /live, /slow, /missing
    // with credentials, and the departed client.
    assert_eq!(REQUEST_THREADS.completions.load(Ordering::Relaxed), 8);
    assert_eq!(REQUEST_THREADS.upstream.load(Ordering::Relaxed), 1);
    assert_eq!(REQUEST_THREADS.timeouts.load(Ordering::Relaxed), 1);
    assert!(
        !REQUEST_THREADS.leaked.load(Ordering::Relaxed),
        "a log record contained a credential"
    );
    assert!(TcpStream::connect(admin).await.is_err());
    assert!(TcpStream::connect(proxy).await.is_err());
    Ok(())
}

/// Writes one raw HTTP/1.1 request and reads the reply until the server closes or 2 s pass.
pub(crate) async fn exchange_raw(
    proxy: std::net::SocketAddr,
    request: &str,
) -> Result<String, Box<dyn Error>> {
    let mut stream = TcpStream::connect(proxy).await?;
    stream.write_all(request.as_bytes()).await?;
    let mut reply = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = timeout(Duration::from_secs(2), stream.read(&mut buffer))
            .await
            .map_err(|_| {
                format!(
                    "no reply to {request:?}; read so far {:?}",
                    String::from_utf8_lossy(&reply)
                )
            })??;
        if read == 0 {
            break;
        }
        reply.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&reply);
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().to_owned())
                })
                .and_then(|value| value.parse::<usize>().ok());
            if length.is_some_and(|length| body.len() >= length) {
                break;
            }
        }
    }
    Ok(String::from_utf8(reply)?)
}

#[tokio::test]
async fn refuses_to_start_https_with_an_invalid_default_certificate() {
    let dir = tempfile::TempDir::new().unwrap();
    let chain = dir.path().join("tls.crt");
    std::fs::write(&chain, "not a certificate").unwrap();
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        tls: vanguard_config::TlsSettings {
            listener: Some(vanguard_config::TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: Some(vanguard_config::CertificateFiles {
                    chain: chain.clone(),
                    key: dir.path().join("tls.key"),
                }),
                certificates: Vec::new(),
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    };
    let Err(error) = Gateway::bind(&config).await else {
        panic!("startup was not refused");
    };
    assert!(
        error.to_string().contains(&*chain.to_string_lossy()),
        "{error}"
    );
}
