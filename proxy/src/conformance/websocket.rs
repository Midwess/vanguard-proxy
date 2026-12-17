//! WebSockets over HTTP/1.1 Upgrade, over cleartext and TLS.

use super::{BOTH, Harness, SHORT_READ_TIMEOUT_MS, Stream, TestResult, Transport, with_gateway};
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{
        Error as WsError, Message,
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
        protocol::Role,
    },
};

type Socket = WebSocketStream<Box<dyn Stream>>;
type Handshake = tokio_tungstenite::tungstenite::handshake::client::Response;

async fn open(
    h: &Harness,
    transport: Transport,
    headers: &[(&str, &str)],
) -> Result<(Socket, Handshake), WsError> {
    open_at(h, transport, "/ws", headers).await
}

async fn open_at(
    h: &Harness,
    transport: Transport,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(Socket, Handshake), WsError> {
    let mut request = format!("ws://gateway.test{path}").into_client_request()?;
    for (name, value) in headers {
        request.headers_mut().insert(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    let stream = h.connect(transport, &[b"http/1.1"]).await;
    client_async(request, stream).await
}

async fn next_data(socket: &mut Socket) -> Message {
    loop {
        let message = socket.next().await.expect("an open socket").unwrap();
        if message.is_text() || message.is_binary() || message.is_pong() || message.is_close() {
            return message;
        }
    }
}

#[tokio::test]
async fn messages_echo_in_both_directions() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let sessions = h.upstream.websocket_sessions.get();
            let (mut socket, response) = open(
                h,
                transport,
                &[("sec-websocket-protocol", "chat, superchat")],
            )
            .await?;
            assert_eq!(response.status(), 101, "{transport:?}");
            assert_eq!(response.headers()["sec-websocket-protocol"], "chat");

            socket.send(Message::text("hello")).await?;
            assert_eq!(next_data(&mut socket).await, Message::text("hello"));

            let large: Vec<u8> = (0..1024 * 1024u32).map(|i| (i % 253) as u8).collect();
            socket.send(Message::binary(large.clone())).await?;
            assert_eq!(next_data(&mut socket).await, Message::binary(large));

            for index in 0..50 {
                socket.send(Message::text(format!("burst {index}"))).await?;
            }
            for index in 0..50 {
                assert_eq!(
                    next_data(&mut socket).await,
                    Message::text(format!("burst {index}"))
                );
            }

            socket
                .send(Message::Ping(b"are you there".to_vec().into()))
                .await?;
            assert_eq!(
                next_data(&mut socket).await,
                Message::Pong(b"are you there".to_vec().into())
            );

            socket.close(None).await?;
            assert!(
                next_data(&mut socket).await.is_close(),
                "{transport:?}: close answered"
            );
            assert_eq!(h.upstream.websocket_sessions.get(), sessions + 1);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_refused_upgrade_returns_the_upstream_answer() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            match open(h, transport, &[("x-ws-reject", "1")]).await {
                Err(WsError::Http(response)) => assert_eq!(response.status(), 403),
                Err(other) => panic!("{transport:?}: unexpected error {other}"),
                Ok(_) => panic!("{transport:?}: the upgrade was accepted"),
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_header_listed_in_connection_never_reaches_the_replica() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            // The replica refuses any handshake that carries `x-ws-reject`; ingress removes
            // it because the client lists it, and the upgrade still switches.
            let (mut socket, response) = open(
                h,
                transport,
                &[("connection", "Upgrade, x-ws-reject"), ("x-ws-reject", "1")],
            )
            .await
            .map_err(|error| format!("{transport:?}: {error}"))?;
            assert_eq!(response.status(), 101);
            socket.send(Message::text("listed")).await?;
            assert_eq!(next_data(&mut socket).await, Message::text("listed"));
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn many_sockets_share_a_worker_without_mixing() -> TestResult {
    with_gateway(async |h| {
        let mut sockets = Vec::new();
        for index in 0..20 {
            let transport = if index % 2 == 0 {
                Transport::Cleartext
            } else {
                Transport::Tls
            };
            sockets.push(open(h, transport, &[]).await?.0);
        }
        for (index, socket) in sockets.iter_mut().enumerate() {
            socket
                .send(Message::text(format!("socket {index}")))
                .await?;
        }
        for (index, socket) in sockets.iter_mut().enumerate() {
            assert_eq!(
                next_data(socket).await,
                Message::text(format!("socket {index}"))
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_idle_tunnel_closes_after_the_read_timeout_and_traffic_keeps_it_open() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let (mut socket, _) = open_at(h, transport, "/idle/ws", &[]).await?;
            // Traffic in either direction keeps the tunnel open well past the timeout.
            let limit = Duration::from_millis(SHORT_READ_TIMEOUT_MS as u64);
            for index in 0..6 {
                tokio::time::sleep(limit / 2).await;
                socket
                    .send(Message::text(format!("keepalive {index}")))
                    .await?;
                assert_eq!(
                    next_data(&mut socket).await,
                    Message::text(format!("keepalive {index}")),
                    "{transport:?}"
                );
            }
            // Silence past the limit closes both sides.
            let started = Instant::now();
            let ended = timeout(Duration::from_secs(5), socket.next()).await?;
            assert!(
                !matches!(ended, Some(Ok(Message::Text(_) | Message::Binary(_)))),
                "{transport:?}: {ended:?}"
            );
            let waited = started.elapsed();
            assert!(
                waited >= limit - Duration::from_millis(50),
                "{transport:?}: closed after {waited:?}"
            );
            assert!(waited < limit * 4, "{transport:?}: closed after {waited:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_websocket_to_an_http2_replica_is_answered_without_switching() -> TestResult {
    with_gateway(async |h| {
        // HTTP/2 replicas cannot switch protocols: the replica sees a plain GET.
        match open_at(h, Transport::Cleartext, "/h2/ws", &[]).await {
            Err(WsError::Http(response)) => assert_eq!(response.status(), 403),
            Err(other) => panic!("unexpected error {other}"),
            Ok(_) => panic!("the upgrade was accepted"),
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn browser_style_handshakes_switch_with_a_clean_101() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut stream = h.connect(transport, &[b"http/1.1"]).await;
            // Firefox sends `keep-alive, Upgrade`; header values are case-insensitive.
            stream
                .write_all(
                    b"GET /ws HTTP/1.1\r\nHost: gateway.test\r\nConnection: keep-alive, Upgrade\r\n\
                      Upgrade: WebSocket\r\nSec-WebSocket-Version: 13\r\n\
                      Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
                )
                .await?;
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(timeout(Duration::from_secs(5), stream.read_u8()).await??);
            }
            let head = String::from_utf8(head)?.to_ascii_lowercase();
            assert!(head.starts_with("http/1.1 101"), "{transport:?}: {head}");
            assert!(head.contains("\r\nupgrade: websocket\r\n"), "{head}");
            assert!(head.contains("\r\nconnection: upgrade\r\n"), "{head}");
            // RFC 6455's sample key and accept value.
            assert!(
                head.contains("\r\nsec-websocket-accept: s3pplmbitxaq9kygzzhzrbk+xoo=\r\n"),
                "{head}"
            );
            assert!(
                !head.contains("content-length") && !head.contains("transfer-encoding"),
                "{head}"
            );

            let mut socket = WebSocketStream::from_raw_socket(stream, Role::Client, None).await;
            socket.send(Message::text("after a raw handshake")).await?;
            assert_eq!(
                next_data(&mut socket).await,
                Message::text("after a raw handshake")
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stopping_the_gateway_closes_open_tunnels() -> TestResult {
    with_gateway(async |h| {
        let (mut socket, _) = open(h, Transport::Cleartext, &[]).await?;
        socket.send(Message::text("before stop")).await?;
        assert_eq!(next_data(&mut socket).await, Message::text("before stop"));
        h.stop();
        let ended = timeout(Duration::from_secs(3), socket.next()).await?;
        assert!(
            !matches!(ended, Some(Ok(Message::Text(_) | Message::Binary(_)))),
            "{ended:?}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_unrequested_switch_is_a_bad_gateway() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let mut client = h.http1(transport).await;
            let response = client.send_request(super::get("/unasked-101")).await?;
            assert_eq!(response.status(), 502, "{transport:?}");
            // The client connection stays usable.
            let response = client.send_request(super::get("/status/200")).await?;
            assert_eq!(response.status(), 200, "{transport:?}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_switch_never_hands_the_client_internal_headers() -> TestResult {
    with_gateway(async |h| {
        for transport in BOTH {
            let (mut socket, response) = open(h, transport, &[]).await?;
            assert_eq!(response.status(), 101, "{transport:?}");
            assert!(
                response.headers().get("x-internal-session").is_none(),
                "{transport:?}: {:?}",
                response.headers()
            );
            assert_eq!(response.headers()["upgrade"], "websocket");
            socket.send(Message::text("still open")).await?;
            assert_eq!(next_data(&mut socket).await, Message::text("still open"));
        }
        Ok(())
    })
    .await
}
