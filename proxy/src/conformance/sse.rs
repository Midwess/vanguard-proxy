//! Server-sent events: long-lived `text/event-stream` responses delivered as they are
//! produced, over HTTP/1.1 and HTTP/2.

use super::{BOTH, Harness, TestResult, Transport, empty, with_gateway};
use http_body_util::BodyExt;
use hyper::{Request, Response, StatusCode, body::Incoming};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
enum Version {
    Http1,
    Http2,
}

async fn subscribe(
    h: &Harness,
    transport: Transport,
    version: Version,
    target: &str,
    last_event_id: Option<&str>,
) -> Response<Incoming> {
    let mut request = Request::builder().header("accept", "text/event-stream");
    if let Some(id) = last_event_id {
        request = request.header("last-event-id", id);
    }
    match version {
        Version::Http1 => {
            let request = request
                .uri(target)
                .header("host", "gateway.test")
                .body(empty())
                .unwrap();
            h.http1(transport)
                .await
                .send_request(request)
                .await
                .unwrap()
        }
        Version::Http2 => {
            let uri = format!("{}{target}", Harness::base(transport));
            let request = request.uri(uri).body(empty()).unwrap();
            h.http2(transport)
                .await
                .send_request(request)
                .await
                .unwrap()
        }
    }
}

/// Reads events as they arrive, with the time each one was complete.
async fn events(response: Response<Incoming>) -> Vec<(String, Instant)> {
    let mut body = response.into_body();
    let mut buffer = String::new();
    let mut events = Vec::new();
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.unwrap().into_data() else {
            continue;
        };
        buffer.push_str(std::str::from_utf8(&data).unwrap());
        while let Some(end) = buffer.find("\n\n") {
            let event: String = buffer.drain(..end + 2).collect();
            events.push((event, Instant::now()));
        }
    }
    events
}

#[tokio::test]
async fn events_arrive_as_they_are_sent_over_every_transport() -> TestResult {
    with_gateway(async |h| {
        // From an HTTP/1.1 replica and from an h2c replica.
        for (transport, prefix) in BOTH.into_iter().flat_map(|t| [(t, ""), (t, "/h2")]) {
            for version in [Version::Http1, Version::Http2] {
                let started = Instant::now();
                let target = format!("{prefix}/sse?events=4&gap_ms=150");
                let response = subscribe(h, transport, version, &target, Some("41")).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()["content-type"], "text/event-stream");
                assert_eq!(response.headers()["cache-control"], "no-cache");
                let events = events(response).await;
                let label = format!("{transport:?} {version:?} {prefix}");
                assert_eq!(events.len(), 4, "{label}: {events:?}");
                assert!(events[0].0.contains("data: resumed after 41"), "{label}");
                assert!(
                    events[3].0.starts_with("id: 3\nevent: tick\ndata: event 3"),
                    "{label}"
                );
                // Unbuffered: the first event is not held until the stream ends, and each
                // later event arrives about one gap after the previous one.
                assert!(
                    events[0].1.duration_since(started) < Duration::from_millis(120),
                    "{label}: first event took {:?}",
                    events[0].1.duration_since(started)
                );
                for pair in events.windows(2) {
                    let gap = pair[1].1.duration_since(pair[0].1);
                    assert!(
                        gap >= Duration::from_millis(100),
                        "{label}: events bunched ({gap:?})"
                    );
                }
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_subscriber_that_leaves_cancels_the_upstream_stream() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            for version in [Version::Http1, Version::Http2] {
                let before = h.upstream.cancelled.get();
                let response =
                    subscribe(h, transport, version, "/sse?events=1000&gap_ms=20", None).await;
                let mut body = response.into_body();
                body.frame().await.expect("a first event").unwrap();
                drop(body);
                let deadline = Instant::now() + Duration::from_secs(3);
                while h.upstream.cancelled.get() == before && Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(
                    h.upstream.cancelled.get() > before,
                    "{transport:?} {version:?}: the upstream kept streaming"
                );
            }
        }
        Ok(())
    })
    .await
}
