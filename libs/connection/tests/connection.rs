use http::{HeaderMap, HeaderValue, Method};
use std::{future::Future, io, net::SocketAddr, pin::pin, task::Poll, thread, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use vanguard_connection::ConnectionStorage;

async fn socket_pair() -> io::Result<(TcpStream, SocketAddr, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = TcpStream::connect(listener.local_addr()?).await?;
    let (server, peer) = listener.accept().await?;
    assert_eq!(peer, client.local_addr()?);
    Ok((server, peer, client))
}

#[tokio::test]
async fn large_payloads_can_be_read_in_chunks_and_answered() -> io::Result<()> {
    let storage = ConnectionStorage::default();
    let (socket, peer, mut client) = socket_pair().await?;
    let mut connection =
        storage.open(socket, peer, Method::GET, "/".into(), HeaderMap::new(), &[])?;
    let payload: Vec<_> = (0..400 * 1024).map(|index| (index % 251) as u8).collect();
    let expected = payload.clone();
    let worker = thread::current().id();
    let receive = async move {
        let mut received = [0; 4096];
        for chunk in expected.chunks(received.len()) {
            let bytes = &mut received[..chunk.len()];
            connection.read_exact(bytes).await?;
            assert_eq!(bytes, chunk);
        }
        assert_eq!(thread::current().id(), worker);
        connection.write_all(b"r").await
    };
    let exchange = async move {
        client.write_all(&payload).await?;
        assert_eq!(client.read_u8().await?, b'r');
        Ok(())
    };
    tokio::try_join!(receive, exchange)?;
    Ok(())
}

#[tokio::test]
async fn reading_metadata_preserves_the_original_request_bytes() -> io::Result<()> {
    let storage = ConnectionStorage::default();
    const REQUEST: &[u8] =
        b"POST /v1/chat?stream=true HTTP/1.1\r\nX-Tag: one\r\nX-Tag: \xff\r\nContent-Length: 4\r\n\r\nbody";
    const URL: &str = "/v1/chat?stream=true";
    let (prefix, remaining) = REQUEST.split_at(REQUEST.len() - 2);
    let (socket, peer, mut client) = socket_pair().await?;
    let mut headers = HeaderMap::new();
    headers.append("x-tag", HeaderValue::from_static("one"));
    headers.append("x-tag", HeaderValue::from_bytes(b"\xff").unwrap());
    headers.insert("content-length", HeaderValue::from_static("4"));
    let mut connection = storage.open(
        socket,
        peer,
        Method::POST,
        URL.into(),
        headers.clone(),
        prefix,
    )?;

    assert_eq!(connection.peer_addr(), peer);
    assert_eq!(connection.method(), Method::POST);
    assert_eq!(connection.url(), URL);
    assert_eq!(connection.headers(), &headers);
    client.write_all(remaining).await?;

    let mut received = [0; REQUEST.len()];
    connection.read_exact(&mut received).await?;
    assert_eq!(received, REQUEST);
    assert_eq!(connection.url(), URL);
    assert_eq!(connection.headers(), &headers);
    Ok(())
}

#[tokio::test]
async fn a_pending_read_can_resume_with_a_smaller_buffer() -> io::Result<()> {
    let storage = ConnectionStorage::default();
    let (socket, peer, mut client) = socket_pair().await?;
    let mut connection =
        storage.open(socket, peer, Method::GET, "/".into(), HeaderMap::new(), &[])?;
    {
        let mut buffer = [0; 16];
        let mut read = pin!(connection.read(&mut buffer));
        std::future::poll_fn(|cx| {
            assert!(read.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    AsyncWriteExt::write_all(&mut connection, b"e").await?;
    assert_eq!(client.read_u8().await?, b'e');
    client.write_all(b"hello").await?;
    for expected in b"hello" {
        let mut byte = [0];
        connection.read_exact(&mut byte).await?;
        assert_eq!(byte, [*expected]);
    }
    connection.into_stream()?.write_all(b"r").await?;
    assert_eq!(client.read_u8().await?, b'r');
    Ok(())
}

#[tokio::test]
async fn forwards_payload_before_client_finishes_sending() -> io::Result<()> {
    let storage = ConnectionStorage::default();
    let (socket, peer, mut client) = socket_pair().await?;
    let mut connection = storage.open(
        socket,
        peer,
        Method::POST,
        "/upload".into(),
        HeaderMap::new(),
        b"head",
    )?;
    let (mut destination, mut upstream) = tokio::io::duplex(4);
    let forward = async {
        let copied = tokio::io::copy(&mut connection, &mut destination).await?;
        destination.shutdown().await?;
        Ok::<_, io::Error>(copied)
    };
    let exchange = async {
        let mut bytes = [0; 4];
        upstream.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"head");

        client.write_all(b"part").await?;
        upstream.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"part");

        client.write_all(b"last").await?;
        client.shutdown().await?;
        upstream.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"last");
        assert_eq!(upstream.read(&mut bytes).await?, 0);
        Ok::<_, io::Error>(())
    };
    let (copied, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(forward, exchange)
    })
    .await??;
    assert_eq!(copied, 12);
    Ok(())
}

#[tokio::test]
async fn rejects_excessive_prefetch() -> io::Result<()> {
    let storage = ConnectionStorage::default();
    let (socket, peer, _client) = socket_pair().await?;
    let result = storage.open(
        socket,
        peer,
        Method::GET,
        "/".into(),
        HeaderMap::new(),
        &vec![0; ConnectionStorage::MAX_PREFIX_BYTES + 1],
    );
    assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
    Ok(())
}
