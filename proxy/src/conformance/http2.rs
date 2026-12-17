//! HTTP/2 through the gateway: h2c with prior knowledge and TLS with ALPN, multiplexing,
//! flow-controlled large bodies, full-duplex streaming, trailers, resets, and translation
//! to HTTP/1.1 replicas (`/…`) and h2c replicas (`/h2/…`).

use super::{
    BOTH, ClientBody, Harness, TestResult, Transport, body, channel, collect, empty,
    upstream::checksum, with_gateway,
};
use futures_util::future::join_all;
use http_body_util::BodyExt;
use hyper::{
    Method, Request, StatusCode, Version,
    body::{Body, Frame},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, timeout};

fn request(
    transport: Transport,
    method: &str,
    path: &str,
    body: ClientBody,
) -> Request<ClientBody> {
    Request::builder()
        .method(method)
        .uri(format!("{}{path}", Harness::base(transport)))
        .body(body)
        .unwrap()
}

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

/// ALPN protocols a TLS client offers.
type Offer<'a> = &'a [&'a [u8]];

#[tokio::test]
async fn tls_clients_get_http2_when_they_offer_it() -> TestResult {
    with_gateway(async |h| {
        let offers: [(Offer, Option<&[u8]>); 3] = [
            (&[b"h2", b"http/1.1"], Some(b"h2")),
            (&[b"http/1.1"], Some(b"http/1.1")),
            (&[], None),
        ];
        for (offered, chosen) in offers {
            let stream =
                crate::tls::testing::connect(&h.ca.client(offered), h.https, "gateway.test")
                    .await?;
            assert_eq!(
                stream.get_ref().1.alpn_protocol(),
                chosen,
                "offered {offered:?}"
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn versions_translate_between_client_and_replica() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut h2 = h.http2(transport).await;
            let mut h1 = h.http1(transport).await;
            for (path, upstream_version) in
                [("/describe", "HTTP/1.1"), ("/h2/describe", "HTTP/2.0")]
            {
                let response = h2
                    .send_request(request(transport, "GET", path, empty()))
                    .await?;
                assert_eq!(response.version(), Version::HTTP_2);
                let seen = json(&collect(response).await.0);
                assert_eq!(
                    seen["version"], upstream_version,
                    "{transport:?} h2 -> {path}"
                );
                assert_eq!(
                    seen["uri"]
                        .as_str()
                        .unwrap()
                        .rsplit_once("/describe")
                        .map(|(_, q)| q),
                    Some("")
                );

                let mut over_h1 = super::get(path);
                *over_h1.version_mut() = Version::HTTP_11;
                let response = h1.send_request(over_h1).await?;
                assert_eq!(response.version(), Version::HTTP_11);
                let seen = json(&collect(response).await.0);
                assert_eq!(
                    seen["version"], upstream_version,
                    "{transport:?} h1 -> {path}"
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cookies_split_by_http2_are_joined_for_http1_replicas() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            // HTTP/2 clients may send each cookie as its own field (RFC 9113 §8.2.3); an
            // HTTP/1.1 replica must receive one `cookie` joined with "; ".
            let mut to_h1 = request(transport, "GET", "/describe", empty());
            to_h1.headers_mut().append("cookie", "a=1".parse()?);
            to_h1.headers_mut().append("cookie", "b=2".parse()?);
            let seen = json(&collect(client.send_request(to_h1).await?).await.0);
            assert_eq!(
                seen["headers"]["cookie"],
                json!(["a=1; b=2"]),
                "{transport:?}"
            );

            let mut to_h2 = request(transport, "GET", "/h2/describe", empty());
            to_h2.headers_mut().append("cookie", "a=1".parse()?);
            to_h2.headers_mut().append("cookie", "b=2".parse()?);
            let seen = json(&collect(client.send_request(to_h2).await?).await.0);
            let cookies: Vec<&str> = seen["headers"]["cookie"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|value| value.as_str().unwrap().split("; "))
                .collect();
            assert_eq!(cookies, ["a=1", "b=2"], "{transport:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn many_streams_multiplex_on_one_connection() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            // Learn the stream limit before the burst (see the gRPC concurrency test).
            collect(
                client
                    .send_request(request(transport, "GET", "/status/204", empty()))
                    .await?,
            )
            .await;
            let streams = (0..96).map(|index| {
                let mut client = client.clone();
                async move {
                    let (path, payload) = match index % 3 {
                        0 => ("/echo", format!("payload {index}")),
                        1 => ("/h2/echo", format!("payload {index}")),
                        _ => ("/chunked", String::new()),
                    };
                    let response = client
                        .send_request(request(transport, "POST", path, body(payload.clone())))
                        .await
                        .unwrap();
                    let (bytes, _) = collect(response).await;
                    (index, payload, bytes)
                }
            });
            for (index, payload, bytes) in join_all(streams).await {
                if index % 3 == 2 {
                    assert_eq!(bytes, "first second third", "{transport:?}");
                } else {
                    assert_eq!(bytes, payload.as_bytes(), "{transport:?} stream {index}");
                }
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn large_bodies_pass_under_flow_control() -> TestResult {
    with_gateway(async |h| {
        let large: Vec<u8> = (0..16 * 1024 * 1024u32).map(|i| (i % 241) as u8).collect();
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            for path in ["/echo", "/h2/echo"] {
                let response = client
                    .send_request(request(transport, "POST", path, body(large.clone())))
                    .await?;
                let (echoed, _) = collect(response).await;
                assert_eq!(echoed.len(), large.len(), "{transport:?} {path}");
                assert_eq!(checksum(&echoed), checksum(&large), "{transport:?} {path}");
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn streams_are_full_duplex_to_either_replica_protocol() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            for path in ["/echo", "/h2/echo"] {
                let (sender, request_body) = channel();
                sender.send(Frame::data("chunk 0".into())).await?;
                let response = client
                    .send_request(request(transport, "POST", path, request_body))
                    .await?;
                let mut response_body = response.into_body();
                // Each chunk must come back before the next one is sent.
                for round in 0..10 {
                    let frame = timeout(Duration::from_secs(2), response_body.frame())
                        .await
                        .unwrap_or_else(|_| {
                            panic!("{transport:?} {path}: round {round} was buffered")
                        })
                        .expect("an open stream")?;
                    assert_eq!(frame.into_data().unwrap(), format!("chunk {round}"));
                    sender
                        .send(Frame::data(format!("chunk {}", round + 1).into()))
                        .await?;
                }
                drop(sender);
                let rest = response_body.collect().await?.to_bytes();
                assert_eq!(rest, "chunk 10", "{transport:?} {path}");
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn trailers_pass_in_both_directions() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            // Response trailers, from an HTTP/1.1 replica and from an h2c replica.
            for path in ["/chunked", "/h2/chunked"] {
                let mut get = request(transport, "GET", path, empty());
                get.headers_mut().insert("te", "trailers".parse()?);
                let response = client.send_request(get).await?;
                let declared: Vec<_> = response.headers().get_all("trailer").iter().collect();
                assert_eq!(declared, ["x-trailer"], "{transport:?} {path}");
                let (bytes, trailers) = collect(response).await;
                assert_eq!(bytes, "first second third");
                let trailers = trailers.expect("trailers");
                assert_eq!(trailers.len(), 1, "{transport:?} {path}: {trailers:?}");
                assert_eq!(trailers["x-trailer"], "end", "{transport:?} {path}");
            }
            // Request trailers, to an h2c replica.
            let (sender, request_body) = channel();
            sender.send(Frame::data("body".into())).await?;
            let mut trailers = hyper::HeaderMap::new();
            trailers.insert("x-request-trailer", "sent".parse()?);
            trailers.append("x-internal-user", "forged".parse()?);
            trailers.append("x-internal-user", "also-forged".parse()?);
            trailers.insert("x-internal", "bare".parse()?);
            sender.send(Frame::trailers(trailers)).await?;
            drop(sender);
            let mut post = request(transport, "POST", "/h2/describe", request_body);
            post.headers_mut().insert(
                "trailer",
                "X-Internal, x-request-trailer, X-Internal-User".parse()?,
            );
            let response = client.send_request(post).await?;
            let seen = json(&collect(response).await.0);
            assert_eq!(seen["body_bytes"], 4);
            assert_eq!(
                seen["trailers"],
                json!({"x-request-trailer": ["sent"]}),
                "{transport:?}"
            );
            assert_eq!(seen["headers"]["trailer"], json!(["x-request-trailer"]));
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn bodiless_and_error_responses_keep_their_shape() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            for path in ["/status/204", "/status/304", "/h2/status/204"] {
                let response = client
                    .send_request(request(transport, "GET", path, empty()))
                    .await?;
                assert!(
                    response.body().is_end_stream(),
                    "{transport:?} {path} sent a body"
                );
            }
            let mut head = request(transport, "HEAD", "/status/200", empty());
            *head.method_mut() = Method::HEAD;
            let response = client.send_request(head).await?;
            assert_eq!(response.headers()["x-status"], "200");
            assert!(collect(response).await.0.is_empty());
            for path in ["/status/418", "/h2/status/503"] {
                let response = client
                    .send_request(request(transport, "GET", path, empty()))
                    .await?;
                let status = response.status();
                assert!(
                    status == StatusCode::IM_A_TEAPOT || status == StatusCode::SERVICE_UNAVAILABLE
                );
                assert_eq!(
                    collect(response).await.0,
                    format!("status {}", status.as_u16())
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_reset_stream_cancels_its_upstream_and_spares_the_connection() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            for path in ["/slow", "/h2/slow"] {
                let before = h.upstream.cancelled.get();
                let response = client
                    .send_request(request(transport, "GET", path, empty()))
                    .await?;
                let mut response_body = response.into_body();
                response_body.frame().await.expect("a first chunk")?;
                // Dropping the body resets the stream.
                drop(response_body);
                let deadline = Instant::now() + Duration::from_secs(3);
                while h.upstream.cancelled.get() == before && Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(
                    h.upstream.cancelled.get() > before,
                    "{transport:?} {path} kept streaming"
                );
                let response = client
                    .send_request(request(transport, "GET", "/status/200", empty()))
                    .await?;
                assert_eq!(
                    response.status(),
                    StatusCode::OK,
                    "{transport:?}: connection lost"
                );
                collect(response).await;
            }
        }
        Ok(())
    })
    .await
}

/// From an HTTP/1.1 replica (`/internal`) and an h2c replica (`/h2/internal`).
#[tokio::test]
async fn internal_headers_never_reach_the_client() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            for path in ["/internal", "/h2/internal"] {
                let response = client
                    .send_request(request(transport, "GET", path, empty()))
                    .await?;
                assert_eq!(response.status(), StatusCode::OK, "{transport:?} {path}");
                assert_eq!(response.version(), Version::HTTP_2);
                let headers = response.headers();
                let internal: Vec<_> = headers
                    .keys()
                    .filter(|name| name.as_str().starts_with("x-internal"))
                    .collect();
                assert!(internal.is_empty(), "{transport:?} {path}: {internal:?}");
                let cookies: Vec<_> = headers.get_all("set-cookie").iter().collect();
                assert_eq!(cookies, ["a=1", "b=2"], "{transport:?} {path}");
                assert_eq!(headers["x-public"], "kept");
                assert_eq!(collect(response).await.0, "internal");
            }
        }
        Ok(())
    })
    .await
}
