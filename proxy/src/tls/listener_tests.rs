//! The HTTPS listener through real sockets: ALPN, SNI, and the shared pipeline.

use super::testing::{TestCa, connect};
use crate::{Gateway, ProxyConfig, routing::Snapshot};
use http_body_util::{BodyExt, Empty};
use hyper::{Request, StatusCode, Version, body::Bytes, client::conn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{error::Error, net::SocketAddr, time::Duration};
use tempfile::TempDir;
use tokio::{net::TcpStream, time::timeout};
use vanguard_config::{TlsListenerConfig, TlsSettings};
use vanguard_postgres::{
    models::{plugins, routes},
    routing::SnapshotRows,
};

type TestResult = Result<(), Box<dyn Error>>;

/// `/secure` only on HTTPS and `/cleartext` only on the cleartext listener. Any other
/// request falls through to a catch-all route that marks its responses with `x-fallback`,
/// so no request goes unmatched (unmatched completions count in another test's logger).
fn snapshot() -> Snapshot {
    let route = |id: &str, prefix: &str, priority: i32, listeners: &[&str]| routes::Model {
        id: id.into(),
        name: id.into(),
        priority,
        path_prefix: Some(prefix.into()),
        listeners: listeners.iter().map(|name| (*name).to_owned()).collect(),
        ..crate::fixtures::route()
    };
    Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        // No route has replicas: every request is answered 503.
        routes: vec![
            route("secure", "/secure", 10, &["proxy_tls"]),
            route("cleartext", "/cleartext", 10, &["proxy"]),
            route("fallback", "/", 0, &[]),
        ],
        plugins: vec![plugins::Model {
            id: "fallback-marker".into(),
            service_id: "service".into(),
            route_id: Some("fallback".into()),
            name: "response-transformer".into(),
            config: serde_json::json!({"add": {"headers": ["x-fallback:yes"]}}),
            enabled: true,
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap()
}

/// The response's version and status, and whether the catch-all route answered.
struct Answer {
    version: Version,
    status: StatusCode,
    fallback: bool,
}

async fn get_h1(
    stream: impl hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    path: &str,
) -> Result<Answer, Box<dyn Error>> {
    let (mut client, connection) = conn::http1::handshake(stream).await?;
    tokio::spawn(connection);
    let response = client
        .send_request(
            Request::builder()
                .uri(path)
                .header("host", "gateway.test")
                .body(Empty::<Bytes>::new())?,
        )
        .await?;
    let answer = Answer {
        version: response.version(),
        status: response.status(),
        fallback: response.headers().contains_key("x-fallback"),
    };
    response.into_body().collect().await?;
    Ok(answer)
}

async fn probe(cleartext: SocketAddr, https: SocketAddr, ca: &TestCa) -> TestResult {
    // HTTP/1.1 chosen by ALPN.
    let stream = connect(&ca.client(&[b"http/1.1"]), https, "gateway.test").await?;
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"http/1.1"[..]));
    let answer = get_h1(TokioIo::new(stream), "/secure").await?;
    assert_eq!(answer.version, Version::HTTP_11);
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!answer.fallback, "the HTTPS-only route matched over HTTPS");

    // HTTP/2 chosen by ALPN, on the same pipeline.
    let stream = connect(&ca.client(&[b"h2", b"http/1.1"]), https, "gateway.test").await?;
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (mut client, connection) =
        conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    let response = client
        .send_request(
            Request::builder()
                .uri("https://gateway.test/secure")
                .body(Empty::<Bytes>::new())?,
        )
        .await?;
    assert_eq!(response.version(), Version::HTTP_2);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key("x-fallback"));

    // Routes keep their listener restrictions on both sides.
    let stream = connect(&ca.client(&[b"http/1.1"]), https, "gateway.test").await?;
    assert!(get_h1(TokioIo::new(stream), "/cleartext").await?.fallback);
    let plain = |path| async move {
        get_h1(TokioIo::new(TcpStream::connect(cleartext).await?), path).await
    };
    assert!(plain("/secure").await?.fallback);
    assert!(!plain("/cleartext").await?.fallback);

    // A client that never finishes its handshake does not hold up others.
    let _idle = TcpStream::connect(https).await?;
    let stream = connect(&ca.client(&[b"http/1.1"]), https, "gateway.test").await?;
    let answer = get_h1(TokioIo::new(stream), "/secure").await?;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[tokio::test]
async fn serves_http1_and_h2_over_tls_through_the_same_pipeline() -> TestResult {
    let dir = TempDir::new()?;
    let ca = TestCa::new();
    let (default, _) = ca.issue(dir.path(), "default", &["gateway.test"]);
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        tls: TlsSettings {
            listener: Some(TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: Some(default),
                certificates: Vec::new(),
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    };
    let gateway = Gateway::bind(&config).await?;
    let cleartext = gateway.proxy_addr()?;
    let https = gateway.https_addr()?.expect("HTTPS is enabled");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot(), Default::default(), None, async {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await?;
                Ok::<_, Box<dyn Error>>(())
            },
            async {
                let result = probe(cleartext, https, &ca).await;
                let _ = stop.send(());
                result
            },
        )
    })
    .await??;
    Ok(())
}

/// The leaf certificate the listener serves for `server_name`.
async fn served(ca: &TestCa, https: SocketAddr, server_name: &str) -> Vec<u8> {
    let stream = connect(&ca.client(&[b"http/1.1"]), https, server_name)
        .await
        .unwrap();
    stream.get_ref().1.peer_certificates().unwrap()[0].to_vec()
}

#[tokio::test]
async fn reloads_valid_certificates_and_keeps_serving_after_a_failed_reload() -> TestResult {
    let dir = TempDir::new()?;
    let ca = TestCa::new();
    let (default, first) = ca.issue(dir.path(), "default", &["gateway.test"]);
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        tls: TlsSettings {
            listener: Some(TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: Some(default.clone()),
                certificates: Vec::new(),
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    };
    let (reloads, requests) = tokio::sync::mpsc::channel(1);
    let gateway = Gateway::bind(&config)
        .await?
        .reload_certificates_on(requests);
    let https = gateway.https_addr()?.expect("HTTPS is enabled");
    let reload = |reloads: tokio::sync::mpsc::Sender<_>| async move {
        let (done, result) = tokio::sync::oneshot::channel();
        reloads.send(done).await.unwrap();
        result.await.unwrap()
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot(), Default::default(), None, async {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await?;
                Ok::<_, Box<dyn Error>>(())
            },
            async {
                assert_eq!(served(&ca, https, "gateway.test").await, first);

                // A valid replacement is served to new connections.
                let (_, second) = ca.issue(dir.path(), "default", &["gateway.test"]);
                reload(reloads.clone()).await?;
                assert_eq!(served(&ca, https, "gateway.test").await, second);

                // A broken key fails the reload; the active certificate stays.
                std::fs::write(&default.key, "-----BEGIN PRIVATE KEY-----\nAAAA\n")?;
                let error = reload(reloads.clone()).await.unwrap_err();
                assert!(error.to_string().contains("default.key"), "{error}");
                assert!(!error.to_string().contains("AAAA"), "{error}");
                assert_eq!(served(&ca, https, "gateway.test").await, second);
                let _ = stop.send(());
                Ok(())
            },
        )
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn the_listener_selects_certificates_by_sni() -> TestResult {
    let dir = TempDir::new()?;
    let ca = TestCa::new();
    // The default also names 127.0.0.1, so a client dialing the IP (no SNI) can verify it.
    let (default, default_der) = ca.issue(dir.path(), "default", &["default.test", "127.0.0.1"]);
    let (wildcard, wildcard_der) = ca.issue(dir.path(), "wildcard", &["*.example.com"]);
    let (exact, exact_der) = ca.issue(dir.path(), "exact", &["api.example.com"]);
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        tls: TlsSettings {
            listener: Some(TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: Some(default),
                certificates: vec![wildcard, exact],
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    };
    let gateway = Gateway::bind(&config).await?;
    let https = gateway.https_addr()?.expect("HTTPS is enabled");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot(), Default::default(), None, async {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await?;
                Ok::<_, Box<dyn Error>>(())
            },
            async {
                assert_eq!(served(&ca, https, "api.example.com").await, exact_der);
                assert_eq!(served(&ca, https, "orders.example.com").await, wildcard_der);
                // No SNI when dialing an IP address.
                assert_eq!(served(&ca, https, "127.0.0.1").await, default_der);
                // An unknown name gets the default, which the client may then reject.
                let unverified = super::testing::unverified_client();
                for name in ["unknown.test", "a.b.example.com"] {
                    let stream = connect(&unverified, https, name).await?;
                    let leaf = stream.get_ref().1.peer_certificates().unwrap()[0].to_vec();
                    assert_eq!(leaf, default_der, "{name}");
                }
                let _ = stop.send(());
                Ok(())
            },
        )
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn grpc_status_trailers_cross_the_tls_listener_unchanged() -> TestResult {
    tokio::task::LocalSet::new()
        .run_until(async {
            use crate::upstream::testing::{Speaks, TestUpstream};
            use vanguard_postgres::models::{replica_group_memberships, replica_groups, replicas};
            let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
            let dir = TempDir::new()?;
            let ca = TestCa::new();
            let (default, _) = ca.issue(dir.path(), "default", &["gateway.test"]);
            let config = ProxyConfig {
                proxy_addr: ([127, 0, 0, 1], 0).into(),
                admin_addr: None,
                tls: TlsSettings {
                    listener: Some(TlsListenerConfig {
                        addr: ([127, 0, 0, 1], 0).into(),
                        default_certificate: Some(default),
                        certificates: Vec::new(),
                    }),
                    upstream_ca_bundle: None,
                },
                ..ProxyConfig::default()
            };
            let snapshot = Snapshot::compile(SnapshotRows {
                revision: 1,
                services: vec![crate::fixtures::service()],
                routes: vec![routes::Model {
                    id: "grpc".into(),
                    name: "grpc".into(),
                    path_prefix: Some("/pkg.Service/".into()),
                    ..crate::fixtures::route()
                }],
                replica_groups: vec![replica_groups::Model {
                    id: "g".into(),
                    service_id: "service".into(),
                    route_id: "grpc".into(),
                    name: "g".into(),
                    priority: 0,
                }],
                replicas: vec![replicas::Model {
                    readiness_path: None,
                    service_id: "service".into(),
                    id: "replica".into(),
                    ip: None,
                    url: format!("grpc://{}/", upstream.addr),
                    weight: 1,
                    ..crate::fixtures::replica()
                }],
                memberships: vec![replica_group_memberships::Model {
                    service_id: "service".into(),
                    replica_id: "replica".into(),
                    replica_group_id: "g".into(),
                }],
                signing_key: Some(crate::fixtures::signing_key_row()),
                ..Default::default()
            })?;
            let gateway = Gateway::bind(&config).await?;
            let https = gateway.https_addr()?.expect("HTTPS is enabled");
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            timeout(Duration::from_secs(10), async {
                tokio::try_join!(
                    async {
                        gateway
                            .serve(snapshot, Default::default(), None, async {
                                let _ = stopped.await;
                                Ok(())
                            })
                            .await?;
                        Ok::<_, Box<dyn Error>>(())
                    },
                    async {
                        let stream = connect(&ca.client(&[b"h2"]), https, "gateway.test").await?;
                        let (mut client, connection) =
                            conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                                .await?;
                        tokio::spawn(connection);
                        let response = client
                            .send_request(
                                Request::builder()
                                    .method("POST")
                                    .uri("https://gateway.test/pkg.Service/Call")
                                    .header("content-type", "application/grpc")
                                    .header("te", "trailers")
                                    .header("x-want-grpc-status", "7")
                                    .body(Empty::<Bytes>::new())?,
                            )
                            .await?;
                        assert_eq!(response.status(), StatusCode::OK);
                        let collected = response.into_body().collect().await?;
                        let trailers = collected.trailers().expect("trailers");
                        assert_eq!(trailers["grpc-status"], "7");
                        assert_eq!(trailers["grpc-message"], "done");
                        let _ = stop.send(());
                        Ok(())
                    },
                )
            })
            .await??;
            Ok(())
        })
        .await
}
