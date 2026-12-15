use super::{Gateway, ProxyConfig, routing::Snapshot};
use http_body_util::{BodyExt, Empty};
use hyper::{Request, StatusCode, Version, body::Bytes, client::conn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    error::Error,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, ThreadId},
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};
use vanguard_postgres::{
    models::{routes, services},
    routing::SnapshotRows,
};

struct RequestThreads {
    owner: OnceLock<ThreadId>,
    admin: AtomicBool,
    proxy: AtomicBool,
}

impl log::Log for RequestThreads {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let current = thread::current();
        let observed = match record.module_path() {
            Some("vanguard_admin") => {
                assert_eq!(self.owner.get(), Some(&current.id()));
                &self.admin
            }
            Some("vanguard_proxy::pipeline") => {
                // Other tests in this process drive the pipeline on their own threads.
                let worker = current
                    .name()
                    .is_some_and(|name| name.starts_with("vanguard-proxy-"));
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
        }],
        plugins: Vec::new(),
        networks: Vec::new(),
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

        stop.send(()).expect("gateway is running");
        Ok::<(), Box<dyn Error>>(())
    };

    timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot, None, async {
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
    assert!(TcpStream::connect(admin).await.is_err());
    assert!(TcpStream::connect(proxy).await.is_err());
    Ok(())
}
