//! gRPC through the gateway: unary and all three streaming shapes, metadata, status in
//! trailers and in trailers-only responses, large messages, multiplexing, and
//! cancellation. Clients use h2c and TLS with ALPN `h2`; the replica speaks h2c.

use super::{
    BOTH, ClientBody, Harness, TestResult, Transport, body, channel,
    upstream::{checksum, grpc_frame, grpc_messages},
    with_gateway,
};
use futures_util::future::join_all;
use http_body_util::BodyExt;
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Body, Frame, Incoming},
};
use serde_json::Value;
use std::{collections::VecDeque, time::Duration};
use tokio::time::{Instant, timeout};

fn call(transport: Transport, method: &str, body: ClientBody) -> Request<ClientBody> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "{}/conformance.Echo/{method}",
            Harness::base(transport)
        ))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(body)
        .unwrap()
}

/// Reads length-prefixed messages as they arrive, then the trailers.
struct Reader {
    body: Incoming,
    buffer: Vec<u8>,
    ready: VecDeque<Vec<u8>>,
    trailers: Option<HeaderMap>,
}

impl Reader {
    fn new(response: Response<Incoming>) -> Self {
        Self {
            body: response.into_body(),
            buffer: Vec::new(),
            ready: VecDeque::new(),
            trailers: None,
        }
    }

    async fn next(&mut self) -> Option<Vec<u8>> {
        loop {
            if let Some(message) = self.ready.pop_front() {
                return Some(message);
            }
            let frame = self.body.frame().await?.expect("a readable stream");
            match frame.into_data() {
                Ok(data) => {
                    self.buffer.extend_from_slice(&data);
                    self.ready.extend(grpc_messages(&mut self.buffer));
                }
                Err(frame) => self.trailers = frame.into_trailers().ok(),
            }
        }
    }

    async fn all(mut self) -> (Vec<Vec<u8>>, Option<HeaderMap>) {
        let mut messages = Vec::new();
        while let Some(message) = self.next().await {
            messages.push(message);
        }
        assert!(self.buffer.is_empty(), "a partial message was left");
        (messages, self.trailers)
    }
}

fn status(trailers: &Option<HeaderMap>) -> &str {
    trailers
        .as_ref()
        .and_then(|trailers| trailers.get("grpc-status"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or("<missing>")
}

#[tokio::test]
async fn unary_calls_carry_messages_metadata_and_status() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let mut request = call(transport, "Unary", body(grpc_frame(b"hello")));
            request.headers_mut().insert("x-meta", "plain".parse()?);
            request
                .headers_mut()
                .insert("x-meta-bin", "AAEC/w==".parse()?);
            let response = client.send_request(request).await?;
            assert_eq!(response.status(), StatusCode::OK, "{transport:?}");
            assert_eq!(response.headers()["content-type"], "application/grpc");
            let (messages, trailers) = Reader::new(response).all().await;
            assert_eq!(messages, [b"hello".to_vec()], "{transport:?}");
            assert_eq!(status(&trailers), "0");
            let trailers = trailers.unwrap();
            assert_eq!(trailers["x-echo-meta"], "plain");
            assert_eq!(trailers["x-echo-meta-bin"], "AAEC/w==");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn request_metadata_reaches_the_service_unchanged() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let mut request = call(transport, "Headers", body(grpc_frame(b"")));
            for (name, value) in [
                ("grpc-timeout", "5S"),
                ("grpc-encoding", "identity"),
                ("grpc-accept-encoding", "identity,gzip"),
                ("user-agent", "grpc-rust/1.0"),
                ("authorization", "Bearer token"),
                ("trace-bin", "AAECAwQ="),
            ] {
                request.headers_mut().insert(name, value.parse()?);
            }
            let response = client.send_request(request).await?;
            let (messages, trailers) = Reader::new(response).all().await;
            assert_eq!(status(&trailers), "0", "{transport:?}");
            let seen: Value = serde_json::from_slice(&messages[0])?;
            for (name, value) in [
                ("te", "trailers"),
                ("content-type", "application/grpc"),
                ("grpc-timeout", "5S"),
                ("grpc-encoding", "identity"),
                ("grpc-accept-encoding", "identity,gzip"),
                ("user-agent", "grpc-rust/1.0"),
                ("authorization", "Bearer token"),
                ("trace-bin", "AAECAwQ="),
            ] {
                assert_eq!(
                    seen[name],
                    serde_json::json!([value]),
                    "{transport:?} {name}: {seen}"
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn server_streams_arrive_in_order() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let response = client
                .send_request(call(transport, "ServerStream", body(grpc_frame(b"200"))))
                .await?;
            let (messages, trailers) = Reader::new(response).all().await;
            let expected: Vec<Vec<u8>> =
                (0..200).map(|i| format!("item {i}").into_bytes()).collect();
            assert_eq!(messages, expected, "{transport:?}");
            assert_eq!(status(&trailers), "0");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn client_streams_deliver_every_message() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let (sender, request_body) = channel();
            let response = client.send_request(call(transport, "ClientStream", request_body));
            let feeding = async move {
                let mut total = 0;
                for index in 0..100usize {
                    let message = vec![b'x'; index * 37];
                    total += message.len();
                    sender
                        .send(Frame::data(grpc_frame(&message)))
                        .await
                        .unwrap();
                    if index % 10 == 0 {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                }
                total
            };
            let (response, total) = tokio::join!(response, feeding);
            let (messages, trailers) = Reader::new(response?).all().await;
            assert_eq!(
                messages,
                [format!("100 messages, {total} bytes").into_bytes()],
                "{transport:?}"
            );
            assert_eq!(status(&trailers), "0");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn bidirectional_streams_answer_each_message_before_the_next_is_sent() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let (sender, request_body) = channel();
            sender.send(Frame::data(grpc_frame(b"round 0"))).await?;
            let response = client
                .send_request(call(transport, "Bidi", request_body))
                .await?;
            let mut reader = Reader::new(response);
            // Ping-pong: each reply must come back while the request stream stays open.
            for round in 0..20 {
                let reply = timeout(Duration::from_secs(2), reader.next())
                    .await
                    .unwrap_or_else(|_| panic!("{transport:?}: round {round} was buffered"));
                assert_eq!(reply, Some(format!("round {round}").into_bytes()));
                sender
                    .send(Frame::data(grpc_frame(
                        format!("round {}", round + 1).as_bytes(),
                    )))
                    .await?;
            }
            assert_eq!(reader.next().await, Some(b"round 20".to_vec()));
            drop(sender);
            let (rest, trailers) = reader.all().await;
            assert!(rest.is_empty());
            assert_eq!(status(&trailers), "0", "{transport:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn errors_arrive_as_trailers_only_responses() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let response = client
                .send_request(call(transport, "Fail", body(grpc_frame(b"x"))))
                .await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["grpc-status"], "3", "{transport:?}");
            assert_eq!(response.headers()["grpc-message"], "bad%20argument");
            // Trailers-only means one HEADERS frame that ends the stream; a client that
            // sees an extra empty DATA frame reports a missing status instead.
            assert!(
                response.body().is_end_stream(),
                "{transport:?}: more frames followed"
            );

            let response = client
                .send_request(call(transport, "NoSuchMethod", body(grpc_frame(b"x"))))
                .await?;
            assert_eq!(response.headers()["grpc-status"], "12", "{transport:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn large_messages_pass_intact() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let message: Vec<u8> = (0..4 * 1024 * 1024u32).map(|i| (i % 249) as u8).collect();
            let response = client
                .send_request(call(transport, "Unary", body(grpc_frame(&message))))
                .await?;
            let (messages, trailers) = Reader::new(response).all().await;
            assert_eq!(messages.len(), 1);
            assert_eq!(checksum(&messages[0]), checksum(&message), "{transport:?}");
            assert_eq!(status(&trailers), "0");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_calls_beyond_the_stream_limit_queue_on_one_connection() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            // The gateway allows 32 concurrent streams per connection (design.md bounds
            // them for memory). A client learns that from the first SETTINGS; streams it
            // opens beyond the limit before then are refused with REFUSED_STREAM, which
            // is safe to retry. After one call the client queues the excess itself.
            let warmup = client
                .send_request(call(transport, "Unary", body(grpc_frame(b"warm"))))
                .await?;
            Reader::new(warmup).all().await;
            let calls = (0..100).map(|index| {
                let mut client = client.clone();
                async move {
                    let payload = format!("call {index}");
                    let response = client
                        .send_request(call(
                            transport,
                            "Unary",
                            body(grpc_frame(payload.as_bytes())),
                        ))
                        .await
                        .unwrap();
                    let (messages, trailers) = Reader::new(response).all().await;
                    (payload, messages, status(&trailers).to_owned())
                }
            });
            for (payload, messages, status) in join_all(calls).await {
                assert_eq!(messages, [payload.into_bytes()], "{transport:?}");
                assert_eq!(status, "0");
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_abandoned_call_is_cancelled_upstream() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let before = h.upstream.cancelled.get();
            let pending = client.send_request(call(transport, "Hang", body(grpc_frame(b"x"))));
            // Dropping the call resets the stream, as a client deadline does.
            assert!(timeout(Duration::from_millis(200), pending).await.is_err());
            let deadline = Instant::now() + Duration::from_secs(3);
            while h.upstream.cancelled.get() == before && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                h.upstream.cancelled.get() > before,
                "{transport:?}: the call kept running"
            );
            // The connection still serves new calls.
            let response = client
                .send_request(call(transport, "Unary", body(grpc_frame(b"after"))))
                .await?;
            assert_eq!(Reader::new(response).all().await.0, [b"after".to_vec()]);
        }
        Ok(())
    })
    .await
}

/// The replica adds `x-internal-trace` to its trailers and to trailers-only heads.
#[tokio::test]
async fn internal_metadata_never_reaches_the_client() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http2(transport).await;
            let mut request = call(transport, "Unary", body(grpc_frame(b"hello")));
            request.headers_mut().insert("x-meta", "plain".parse()?);
            let response = client.send_request(request).await?;
            assert_eq!(response.status(), StatusCode::OK, "{transport:?}");
            let (messages, trailers) = Reader::new(response).all().await;
            assert_eq!(messages, [b"hello".to_vec()], "{transport:?}");
            let trailers = trailers.expect("trailers");
            let mut names: Vec<_> = trailers.keys().map(|name| name.as_str()).collect();
            names.sort_unstable();
            assert_eq!(names, ["grpc-status", "x-echo-meta"], "{transport:?}");

            let response = client
                .send_request(call(transport, "Fail", body(grpc_frame(b"x"))))
                .await?;
            assert_eq!(response.headers()["grpc-status"], "3", "{transport:?}");
            assert!(
                response.headers().get("x-internal-trace").is_none(),
                "{transport:?}"
            );
            assert!(response.body().is_end_stream(), "{transport:?}");
        }
        Ok(())
    })
    .await
}
