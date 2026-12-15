use super::{Gateway, ProxyConfig, routing::Snapshot};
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
    models::{plugins, routes, services},
    routing::SnapshotRows,
};

struct RequestThreads {
    owner: OnceLock<ThreadId>,
    admin: AtomicBool,
    proxy: AtomicBool,
    /// `request.complete` records emitted on gateway worker threads.
    completions: AtomicUsize,
}

impl log::Log for RequestThreads {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let current = thread::current();
        let worker = current
            .name()
            .is_some_and(|name| name.starts_with("vanguard-proxy-"));
        if record.module_path() == Some("vanguard_proxy::pipeline::log") && worker {
            // Other tests run gateways in this process too; count this test's routes only.
            let route = record
                .key_values()
                .get(log::kv::Key::from("route"))
                .map(|route| route.to_string());
            // Unmatched requests have no `route` field.
            if matches!(route.as_deref(), Some("orders") | None) {
                self.completions.fetch_add(1, Ordering::Relaxed);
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
    static REQUEST_THREADS: RequestThreads = RequestThreads {
        owner: OnceLock::new(),
        admin: AtomicBool::new(false),
        proxy: AtomicBool::new(false),
        completions: AtomicUsize::new(0),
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
    let snapshot = Snapshot::compile(SnapshotRows {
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
        ..Default::default()
    })?;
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

        // A client that leaves right after sending its request still gets one completion.
        let mut gone = TcpStream::connect(proxy).await?;
        gone.write_all(b"GET /orders HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        drop(gone);

        // Stopping cancels accepts, so let the departed client's request finish first.
        timeout(Duration::from_secs(2), async {
            while REQUEST_THREADS.completions.load(Ordering::Relaxed) < 5 {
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
    // h2: /healthz and /orders; h1: /missing, the oversized POST, and the departed client.
    assert_eq!(REQUEST_THREADS.completions.load(Ordering::Relaxed), 5);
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
