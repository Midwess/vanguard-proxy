//! Forwarding to `https` and `grpcs` replicas: certificates are verified against the
//! replica URL's host even when Vanguard dials a stored IP.

use super::{
    forward_tests::{Setup, get, send},
    testing::{Speaks, TestUpstream},
    tls::UpstreamTls,
};
use crate::tls::{CertificateStore, server_config, testing::TestCa};
use hyper::{Request, StatusCode, Version, body::Bytes};
use std::{fs, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::task::LocalSet;
use vanguard_config::TlsListenerConfig;

/// A TLS test upstream whose certificate, issued by `ca`, names `names`.
async fn upstream(ca: &TestCa, dir: &TempDir, speaks: Speaks, names: &[&str]) -> TestUpstream {
    let (files, _) = ca.issue(dir.path(), "upstream", names);
    let store = CertificateStore::load(&TlsListenerConfig {
        addr: ([127, 0, 0, 1], 0).into(),
        default_certificate: Some(files),
        certificates: Vec::new(),
    })
    .unwrap();
    let config = server_config(Arc::new(store)).unwrap();
    TestUpstream::start_tls(speaks, Duration::ZERO, config).await
}

/// Upstream TLS that trusts `ca` in addition to the public roots.
fn trusting(ca: &TestCa, dir: &TempDir) -> Arc<UpstreamTls> {
    let bundle = dir.path().join("internal-ca.pem");
    fs::write(&bundle, ca.pem()).unwrap();
    Arc::new(UpstreamTls::new(Some(&bundle)).unwrap())
}

#[tokio::test]
async fn verifies_the_url_host_while_dialing_the_stored_ip() {
    LocalSet::new()
        .run_until(async {
            let dir = TempDir::new().unwrap();
            let ca = TestCa::new();
            let upstream = upstream(&ca, &dir, Speaks::Http1, &["replica.internal"]).await;
            let port = upstream.addr.port();
            let gateway = Setup {
                ip: Some("127.0.0.1/32".parse().unwrap()),
                upstream_tls: Some(trusting(&ca, &dir)),
                ..Setup::to(format!("https://replica.internal:{port}/base"))
            }
            .gateway();
            let reply = send(&gateway, get("/r/items")).await;
            assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
            assert_eq!(reply.body["uri"], "/base/r/items");
            assert_eq!(
                reply.body["headers"]["host"],
                format!("replica.internal:{port}")
            );
        })
        .await;
}

#[tokio::test]
async fn rejects_a_certificate_for_another_name() {
    LocalSet::new()
        .run_until(async {
            let dir = TempDir::new().unwrap();
            let ca = TestCa::new();
            let upstream = upstream(&ca, &dir, Speaks::Http1, &["other.internal"]).await;
            let gateway = Setup {
                ip: Some("127.0.0.1/32".parse().unwrap()),
                upstream_tls: Some(trusting(&ca, &dir)),
                ..Setup::to(format!(
                    "https://replica.internal:{}/",
                    upstream.addr.port()
                ))
            }
            .gateway();
            assert_eq!(
                send(&gateway, get("/r")).await.status,
                StatusCode::BAD_GATEWAY
            );
            assert_eq!(upstream.observed.requests.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn an_ip_url_needs_a_matching_ip_subject_alternative_name() {
    LocalSet::new()
        .run_until(async {
            let dir = TempDir::new().unwrap();
            let ca = TestCa::new();
            let with_ip = upstream(&ca, &dir, Speaks::Http1, &["127.0.0.1"]).await;
            let gateway = Setup {
                upstream_tls: Some(trusting(&ca, &dir)),
                ..Setup::to(format!("https://{}/", with_ip.addr))
            }
            .gateway();
            assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);

            let dns_only = upstream(&ca, &dir, Speaks::Http1, &["localhost"]).await;
            let gateway = Setup {
                upstream_tls: Some(trusting(&ca, &dir)),
                ..Setup::to(format!("https://{}/", dns_only.addr))
            }
            .gateway();
            assert_eq!(
                send(&gateway, get("/r")).await.status,
                StatusCode::BAD_GATEWAY
            );
        })
        .await;
}

#[tokio::test]
async fn an_unknown_authority_is_rejected() {
    LocalSet::new()
        .run_until(async {
            let dir = TempDir::new().unwrap();
            let ca = TestCa::new();
            let upstream = upstream(&ca, &dir, Speaks::Http1, &["127.0.0.1"]).await;
            // Public roots only.
            let gateway = Setup::to(format!("https://{}/", upstream.addr)).gateway();
            assert_eq!(
                send(&gateway, get("/r")).await.status,
                StatusCode::BAD_GATEWAY
            );
        })
        .await;
}

#[tokio::test]
async fn grpcs_trailers_reach_the_client_unchanged() {
    LocalSet::new()
        .run_until(async {
            let dir = TempDir::new().unwrap();
            let ca = TestCa::new();
            let upstream = upstream(&ca, &dir, Speaks::H2c, &["grpc.internal"]).await;
            let gateway = Setup {
                ip: Some("127.0.0.1/32".parse().unwrap()),
                upstream_tls: Some(trusting(&ca, &dir)),
                ..Setup::to(format!("grpcs://grpc.internal:{}/", upstream.addr.port()))
            }
            .gateway();
            let request = Request::builder()
                .version(Version::HTTP_2)
                .uri("http://client.example/r/pkg.Service/Call")
                .header("content-type", "application/grpc")
                .header("x-want-grpc-status", "5")
                .body(Bytes::new())
                .unwrap();
            let response = gateway.handle(request, crate::fixtures::client()).await;
            assert_eq!(response.status(), StatusCode::OK);
            let collected = http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap();
            let trailers = collected.trailers().expect("trailers").clone();
            assert_eq!(trailers["grpc-status"], "5");
            let body: serde_json::Value = serde_json::from_slice(&collected.to_bytes()).unwrap();
            assert_eq!(body["version"], "HTTP/2.0");
        })
        .await;
}

#[test]
fn a_ca_bundle_without_certificates_is_rejected_by_file() {
    let dir = TempDir::new().unwrap();
    let bundle = dir.path().join("bundle.pem");
    fs::write(&bundle, "not a certificate").unwrap();
    let error = UpstreamTls::new(Some(&bundle)).err().unwrap();
    assert!(error.to_string().contains("bundle.pem"), "{error}");
    assert!(UpstreamTls::new(Some(&dir.path().join("missing.pem"))).is_err());
}
