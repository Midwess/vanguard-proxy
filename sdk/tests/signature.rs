//! `GatewayVerifier` against a fake admin: key refetch, and the tower layer in front of an
//! axum app, at the top level and inside a nested router.

mod support;

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    extract::Request,
    http::StatusCode,
    routing::get,
};
use std::{num::NonZeroUsize, sync::atomic::Ordering};
use support::{Hop, SigningAdmin, TestSigner, unix_now};
use tower::ServiceExt;
use vanguard_sdk::{GatewayVerifier, SignatureError, VerifiedGatewayRequest};

/// A forward to `orders@1.8.0` replica `orders-7f9c` through route `admin`.
fn forward_hop(hop: u16) -> Hop<'static> {
    Hop {
        request_id: "7f3a9c0e5b2d4f81000000000000002a",
        hop,
        service: "orders@1.8.0",
        replica: "orders-7f9c",
        target: "rt=admin",
        listener: "proxy_tls",
        client_ip: "203.0.113.7",
        signed_headers: &["x-user-id"],
    }
}

/// `GET path` as the replica receives it over HTTP/1.1, signed by `signer`.
fn signed_get(signer: &TestSigner, path: &str, hop: u16) -> Request {
    let mut request = Request::get(path)
        .header("host", "10.0.4.12:8080")
        .header("x-user-id", "u-42")
        .body(Body::empty())
        .unwrap();
    signer.sign(&mut request, &forward_hop(hop), unix_now(), None);
    request
}

async fn orders(admin: &SigningAdmin) -> GatewayVerifier {
    admin.verifier("orders", "1.8.0", "orders-7f9c", &[]).await
}

mod key_refetch {
    use super::*;

    #[tokio::test]
    async fn a_new_generation_is_accepted_after_one_refetch() {
        let first = TestSigner::rfc8032();
        let second = TestSigner::generate(2);
        let admin = SigningAdmin::start(vec![first.published()]).await;
        let verifier = orders(&admin).await;
        *admin.state.keys.lock().unwrap() = vec![first.published(), second.published()];

        let request = signed_get(&second, "/orders/admin", 0);
        let verified = verifier.verify(&request.into_parts().0).await.unwrap();
        assert_eq!(verified.key_generation, 2);
        assert_eq!(admin.key_requests(), 1);
        // Known now: no further admin call.
        let again = signed_get(&second, "/orders/admin", 1);
        verifier.verify(&again.into_parts().0).await.unwrap();
        assert_eq!(admin.key_requests(), 1);
    }

    #[tokio::test]
    async fn concurrent_unknown_generations_make_one_admin_call() {
        let second = TestSigner::generate(2);
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        *admin.state.keys.lock().unwrap() =
            vec![TestSigner::rfc8032().published(), second.published()];
        admin.state.delay_ms.store(200, Ordering::SeqCst);
        let calls = (0..8).map(|hop| {
            let verifier = verifier.clone();
            let parts = signed_get(&second, "/orders/admin", hop).into_parts().0;
            tokio::spawn(async move { verifier.verify(&parts).await })
        });
        let mut accepted = 0;
        for call in calls.collect::<Vec<_>>() {
            match call.await.unwrap() {
                Ok(_) => accepted += 1,
                // Callers during the refetch do not wait for it.
                Err(error) => assert_eq!(error, SignatureError::UnknownKey(2)),
            }
        }
        assert_eq!(admin.key_requests(), 1);
        assert!(accepted >= 1, "the refetching caller verifies");
    }

    #[tokio::test]
    async fn a_second_unknown_generation_within_30_seconds_makes_no_admin_call() {
        let unknown = TestSigner::generate(3);
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        for hop in 0..2 {
            let parts = signed_get(&unknown, "/orders/admin", hop).into_parts().0;
            assert_eq!(
                verifier.verify(&parts).await.unwrap_err(),
                SignatureError::UnknownKey(3)
            );
        }
        assert_eq!(admin.key_requests(), 1);
    }

    #[tokio::test]
    async fn an_unreachable_admin_leaves_the_generation_unknown() {
        let second = TestSigner::generate(2);
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        *admin.state.keys.lock().unwrap() =
            vec![TestSigner::rfc8032().published(), second.published()];
        admin.state.failing.store(true, Ordering::SeqCst);
        let parts = signed_get(&second, "/orders/admin", 0).into_parts().0;
        assert_eq!(
            verifier.verify(&parts).await.unwrap_err(),
            SignatureError::UnknownKey(2)
        );
        // Known generations keep verifying.
        let known = signed_get(&TestSigner::rfc8032(), "/orders/admin", 1);
        verifier.verify(&known.into_parts().0).await.unwrap();
        assert_eq!(admin.key_requests(), 1);
    }
}

#[tokio::test]
async fn build_metadata_is_not_part_of_the_signed_version() {
    // Admin stores `1.8.0+build.7` as `1.8.0`, the version Vanguard signs.
    let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
    let verifier = admin
        .verifier("orders", "1.8.0+build.7", "orders-7f9c", &[])
        .await;
    let request = signed_get(&TestSigner::rfc8032(), "/orders/admin", 0);
    let verified = verifier.verify(&request.into_parts().0).await.unwrap();
    assert_eq!(verified.version, "1.8.0");
}

mod layer {
    use super::*;

    async fn route(Extension(verified): Extension<VerifiedGatewayRequest>) -> String {
        format!(
            "{} {} {} {}",
            verified.route().unwrap(),
            verified.request_id,
            verified.hop,
            verified.signed_headers.len()
        )
    }

    async fn answer(app: Router, request: Request) -> (StatusCode, String) {
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn signed_requests_reach_the_handler_and_others_get_an_empty_401() {
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        let app = Router::new()
            .route("/orders/admin", get(route))
            .layer(verifier.layer());
        let signer = TestSigner::rfc8032();

        let (status, body) = answer(app.clone(), signed_get(&signer, "/orders/admin", 2)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "admin 7f3a9c0e5b2d4f81000000000000002a 2 1");

        let unsigned = Request::get("/orders/admin").body(Body::empty()).unwrap();
        assert_eq!(
            answer(app.clone(), unsigned).await,
            (StatusCode::UNAUTHORIZED, String::new())
        );
        // A request signed for another path.
        let mut moved = signed_get(&signer, "/orders/admin", 3);
        *moved.uri_mut() = "/orders/admin?all=1".parse().unwrap();
        assert_eq!(answer(app, moved).await.0, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a_layer_inside_a_nested_router_verifies_the_full_path() {
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        let inner = Router::new()
            .route("/admin", get(route))
            .layer(verifier.layer());
        let app = Router::new().nest("/orders", inner);
        let signer = TestSigner::rfc8032();
        let (status, body) = answer(app, signed_get(&signer, "/orders/admin", 2)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    #[tokio::test]
    async fn the_replay_cache_refuses_a_repeated_signature() {
        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin)
            .await
            .with_replay_cache(NonZeroUsize::new(64).unwrap());
        let app = Router::new()
            .route("/orders/admin", get(route))
            .layer(verifier.layer());
        let request = signed_get(&TestSigner::rfc8032(), "/orders/admin", 2);
        let header = request.headers()["vanguard-signature"].clone();
        assert_eq!(answer(app.clone(), request).await.0, StatusCode::OK);
        let mut replayed = Request::get("/orders/admin")
            .header("host", "10.0.4.12:8080")
            .header("x-user-id", "u-42")
            .body(Body::empty())
            .unwrap();
        replayed.headers_mut().insert("vanguard-signature", header);
        assert_eq!(answer(app, replayed).await.0, StatusCode::UNAUTHORIZED);
    }

    /// A gRPC client sees `UNAUTHENTICATED` for a refused call: gRPC maps HTTP `401`.
    #[cfg(feature = "tonic")]
    #[tokio::test]
    async fn a_grpc_client_sees_unauthenticated() {
        use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

        #[derive(Default)]
        struct Raw;
        impl Codec for Raw {
            type Encode = Vec<u8>;
            type Decode = Vec<u8>;
            type Encoder = Raw;
            type Decoder = Raw;
            fn encoder(&mut self) -> Raw {
                Raw
            }
            fn decoder(&mut self) -> Raw {
                Raw
            }
        }
        impl Encoder for Raw {
            type Item = Vec<u8>;
            type Error = tonic::Status;
            fn encode(
                &mut self,
                item: Vec<u8>,
                dst: &mut EncodeBuf<'_>,
            ) -> Result<(), tonic::Status> {
                bytes::BufMut::put_slice(dst, &item);
                Ok(())
            }
        }
        impl Decoder for Raw {
            type Item = Vec<u8>;
            type Error = tonic::Status;
            fn decode(
                &mut self,
                src: &mut DecodeBuf<'_>,
            ) -> Result<Option<Vec<u8>>, tonic::Status> {
                let chunk = bytes::Buf::chunk(src).to_vec();
                bytes::Buf::advance(src, chunk.len());
                Ok(Some(chunk))
            }
        }

        let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
        let verifier = orders(&admin).await;
        let app = Router::new()
            .route(
                "/conformance.Echo/Unary",
                axum::routing::post(|| async { "never" }),
            )
            .layer(verifier.layer());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = tonic::client::Grpc::new(channel);
        client.ready().await.unwrap();
        let status = client
            .unary(
                tonic::Request::new(b"ping".to_vec()),
                "/conformance.Echo/Unary".parse().unwrap(),
                Raw,
            )
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated, "{status:?}");
    }
}
