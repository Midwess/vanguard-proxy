//! HTTP/1.1 semantics through the gateway.

use super::{
    BOTH, Harness, TestResult, Transport, body, collect, empty, get, upstream::checksum,
    with_gateway,
};
use hyper::{Method, Request, StatusCode};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

/// Writes `request` on a fresh connection and reads until the gateway closes it.
async fn raw(harness: &Harness, transport: Transport, request: &[u8]) -> String {
    let mut stream = harness.connect(transport, &[b"http/1.1"]).await;
    stream.write_all(request).await.unwrap();
    let mut reply = Vec::new();
    let _ = timeout(Duration::from_secs(5), stream.read_to_end(&mut reply)).await;
    String::from_utf8_lossy(&reply).into_owned()
}

#[tokio::test]
async fn every_method_reaches_the_upstream_with_its_body() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            for method in ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
                let payload = if method == "GET" { "" } else { "payload" };
                let request = Request::builder()
                    .method(method)
                    .uri("/describe")
                    .header("host", "gateway.test")
                    .body(body(payload))?;
                let response = client.send_request(request).await?;
                assert_eq!(response.status(), StatusCode::OK, "{method} {transport:?}");
                let (bytes, _) = collect(response).await;
                let seen = json(&bytes);
                assert_eq!(seen["method"], method);
                assert_eq!(seen["body_bytes"], payload.len());
            }
            // HEAD gets the headers of a GET and no body.
            let mut head = get("/status/200");
            *head.method_mut() = Method::HEAD;
            let response = client.send_request(head).await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["x-status"], "200");
            assert!(collect(response).await.0.is_empty());
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn request_bodies_stream_with_either_framing() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            // Content-Length, 8 MiB, echoed back byte for byte.
            let large: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
            let mut client = h.http1(transport).await;
            let request = Request::builder()
                .method("POST")
                .uri("/echo")
                .header("host", "gateway.test")
                .body(body(large.clone()))?;
            let response = client.send_request(request).await?;
            let (echoed, _) = collect(response).await;
            assert_eq!(echoed.len(), large.len());
            assert_eq!(checksum(&echoed), checksum(&large), "{transport:?}");

            // Chunked, with request trailers.
            let reply = raw(
                h,
                transport,
                b"POST /describe HTTP/1.1\r\nHost: gateway.test\r\nTransfer-Encoding: chunked\r\n\
                  Trailer: X-Internal, x-request-trailer, X-Internal-User\r\nConnection: close\r\n\r\n\
                  5\r\nhello\r\n6\r\n world\r\n0\r\nx-request-trailer: sent\r\n\
                  X-Internal: bare\r\nX-Internal-User: forged\r\n\r\n",
            )
            .await;
            assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
            let (_, body) = reply.split_once("\r\n\r\n").expect("response head");
            let seen = json(body.as_bytes());
            assert_eq!(seen["body_bytes"], 11, "{reply}");
            assert_eq!(seen["body_sha"], checksum(b"hello world"), "{reply}");
            assert_eq!(seen["trailers"], json!({"x-request-trailer": ["sent"]}));
            assert_eq!(seen["headers"]["trailer"], json!(["x-request-trailer"]));
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn response_framing_is_preserved() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            // Unknown length, streamed in chunks.
            let response = client.send_request(get("/chunked")).await?;
            assert_eq!(collect(response).await.0, "first second third");
            // Bodiless statuses stay bodiless.
            for status in [204u16, 304] {
                let response = client
                    .send_request(get(&format!("/status/{status}")))
                    .await?;
                assert_eq!(response.status().as_u16(), status);
                assert!(collect(response).await.0.is_empty());
            }
            // Error statuses pass through with their bodies.
            let response = client.send_request(get("/status/418")).await?;
            assert_eq!(response.status().as_u16(), 418);
            assert_eq!(collect(response).await.0, "status 418");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn trailers_reach_clients_that_accept_them() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            let mut request = get("/chunked");
            request
                .headers_mut()
                .insert("te", "trailers".parse().unwrap());
            let response = client.send_request(request).await?;
            let declared: Vec<_> = response.headers().get_all("trailer").iter().collect();
            assert_eq!(declared, ["x-trailer"], "{transport:?}");
            let (bytes, trailers) = collect(response).await;
            assert_eq!(bytes, "first second third");
            let trailers = trailers.expect("trailers");
            assert_eq!(trailers.len(), 1, "{transport:?}: {trailers:?}");
            assert_eq!(trailers["x-trailer"], "end", "{transport:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn pipelined_requests_are_answered_in_order() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let reply = raw(
                h,
                transport,
                b"GET /status/201 HTTP/1.1\r\nHost: gateway.test\r\n\r\n\
                  GET /status/202 HTTP/1.1\r\nHost: gateway.test\r\n\r\n\
                  GET /status/203 HTTP/1.1\r\nHost: gateway.test\r\nConnection: close\r\n\r\n",
            )
            .await;
            let statuses: Vec<&str> = reply
                .match_indices("HTTP/1.1 ")
                .map(|(at, _)| &reply[at + 9..at + 12])
                .collect();
            assert_eq!(statuses, ["201", "202", "203"], "{transport:?}: {reply}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn http_1_0_and_absolute_form_requests_are_served() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let reply = raw(h, transport, b"GET /status/200 HTTP/1.0\r\nHost: gateway.test\r\n\r\n").await;
            assert!(reply.contains(" 200 OK"), "{reply}");
            assert!(reply.ends_with("status 200"), "{reply}");

            let reply = raw(
                h,
                transport,
                b"GET http://gateway.test/describe?q=1 HTTP/1.1\r\nHost: gateway.test\r\nConnection: close\r\n\r\n",
            )
            .await;
            assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
            assert!(reply.contains(r#""uri":"/describe?q=1""#), "{reply}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn end_to_end_headers_and_the_target_survive_byte_for_byte() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            let request = Request::builder()
                .uri("/describe/%7Euser/a%2Fb?a=1&b=%2F&c=%E2%9C%93&empty=&flag")
                .header("host", "gateway.test")
                .header("x-multi", "first")
                .header("x-multi", "second")
                .header("x-quoted", "\"value, with comma\"")
                .header("connection", "x-hop")
                .header("x-hop", "dropped")
                .header("keep-alive", "timeout=5")
                .header("proxy-authorization", "Basic c2VjcmV0")
                .body(empty())?;
            let response = client.send_request(request).await?;
            let (bytes, _) = collect(response).await;
            let seen = json(&bytes);
            assert_eq!(
                seen["uri"],
                "/describe/%7Euser/a%2Fb?a=1&b=%2F&c=%E2%9C%93&empty=&flag"
            );
            let headers = &seen["headers"];
            assert_eq!(headers["x-multi"], serde_json::json!(["first", "second"]));
            assert_eq!(
                headers["x-quoted"],
                serde_json::json!(["\"value, with comma\""])
            );
            for hop in ["x-hop", "keep-alive", "proxy-authorization"] {
                assert!(headers.get(hop).is_none(), "{hop} forwarded: {headers}");
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn expect_100_continue_uploads_complete() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut stream = h.connect(transport, &[b"http/1.1"]).await;
            stream
                .write_all(
                    b"POST /describe HTTP/1.1\r\nHost: gateway.test\r\nContent-Length: 5\r\n\
                      Expect: 100-continue\r\nConnection: close\r\n\r\n",
                )
                .await?;
            let mut interim = [0u8; 25];
            timeout(Duration::from_secs(5), stream.read_exact(&mut interim)).await??;
            assert!(interim.starts_with(b"HTTP/1.1 100 Continue"), "{interim:?}");
            stream.write_all(b"hello").await?;
            let mut reply = Vec::new();
            let _ = timeout(Duration::from_secs(5), stream.read_to_end(&mut reply)).await;
            let reply = String::from_utf8_lossy(&reply);
            assert!(reply.contains("200 OK"), "{reply}");
            assert!(reply.contains(r#""body_bytes":5"#), "{reply}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn oversized_request_heads_are_refused() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            // Hyper bounds a request head at its 32 KiB read buffer, checked while the head
            // is incomplete, so a head somewhat over 32 KiB can still pass in one read.
            let big = "x".repeat(100 * 1024);
            let request =
                format!("GET /describe HTTP/1.1\r\nHost: gateway.test\r\nx-big: {big}\r\n\r\n");
            let reply = raw(h, transport, request.as_bytes()).await;
            assert!(
                reply.starts_with("HTTP/1.1 431"),
                "{transport:?}: {}",
                &reply[..reply.len().min(80)]
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn only_websocket_upgrades_reach_the_upstream() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            for upgrade in ["h2c", "foo/1.0", "TLS/1.2"] {
                let request = format!(
                    "GET /describe HTTP/1.1\r\nHost: gateway.test\r\nConnection: upgrade, close\r\n\
                     Upgrade: {upgrade}\r\n\r\n"
                );
                let reply = raw(h, transport, request.as_bytes()).await;
                assert!(reply.starts_with("HTTP/1.1 200"), "{upgrade}: {reply}");
                let body = &reply[reply.find("\r\n\r\n").unwrap() + 4..];
                let headers = &json(body.as_bytes())["headers"];
                assert!(
                    headers.get("upgrade").is_none(),
                    "{upgrade} forwarded: {headers}"
                );
                assert!(headers.get("connection").is_none(), "{upgrade}: {headers}");
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn internal_headers_never_reach_the_client() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            let response = client.send_request(get("/internal")).await?;
            assert_eq!(response.status(), StatusCode::OK, "{transport:?}");
            let headers = response.headers();
            let internal: Vec<_> = headers
                .keys()
                .filter(|name| name.as_str().starts_with("x-internal"))
                .collect();
            assert!(internal.is_empty(), "{transport:?}: {internal:?}");
            let cookies: Vec<_> = headers.get_all("set-cookie").iter().collect();
            assert_eq!(cookies, ["a=1", "b=2"], "{transport:?}");
            assert_eq!(headers["x-public"], "kept");
            assert_eq!(collect(response).await.0, "internal");
        }
        Ok(())
    })
    .await
}
