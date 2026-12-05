use super::support::{TestConnector, read_response_headers, start_proxy, stop_proxy};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn plain_http_forward_rewrites_request_and_streams_response_headers_and_body() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let upstream_task = tokio::spawn(async move {
    let mut request = Vec::new();
    let mut buffer = [0; 1024];
    loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0, "proxy should send a complete upstream request");
      request.extend_from_slice(&buffer[..n]);
      if request.windows(4).any(|window| window == b"\r\n\r\n") {
        break;
      }
    }
    let request = String::from_utf8_lossy(&request);
    assert!(request.starts_with("GET /path?q=1 HTTP/1.1\r\n"), "{request}");
    assert!(
      request.to_ascii_lowercase().contains("host: upstream.test\r\n"),
      "{request}"
    );
    assert!(
      request.to_ascii_lowercase().contains("connection: close\r\n"),
      "{request}"
    );
    assert!(
      !request.to_ascii_lowercase().contains("proxy-authorization:"),
      "{request}"
    );

    upstream
        .write_all(
          b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close, X-Internal-Route\r\nX-Internal-Route: secret\r\nX-End-To-End: visible\r\n\r\nhello",
        )
        .await
        .unwrap();
    let mut trailing = Vec::new();
    upstream.read_to_end(&mut trailing).await.unwrap();
    assert!(trailing.is_empty());
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
      .write_all(
        b"GET http://upstream.test/path?q=1 HTTP/1.1\r\nHost: wrong.example\r\nProxy-Authorization: Basic dGVzdA==\r\nConnection: close\r\n\r\n",
      )
      .await
      .unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
    .await
    .expect("upstream response body should stream to the client")
    .unwrap();
  let response = String::from_utf8_lossy(&response);
  let lower = response.to_ascii_lowercase();
  assert!(response.starts_with("HTTP/1.1 200"), "{response}");
  assert!(response.ends_with("hello"), "{response}");
  assert!(lower.contains("x-end-to-end: visible"), "{response}");
  assert!(!lower.contains("x-internal-route"), "{response}");
  upstream_task.await.unwrap();
  stop_proxy(shutdown, server).await;
}

#[tokio::test]
async fn empty_upstream_response_completes_without_waiting_for_a_body_frame() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let upstream_task = tokio::spawn(async move {
    let mut request = Vec::new();
    let mut buffer = [0; 256];
    loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0);
      request.extend_from_slice(&buffer[..n]);
      if request.windows(4).any(|window| window == b"\r\n\r\n") {
        break;
      }
    }
    upstream
      .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
      .await
      .unwrap();
    // Close the upstream side so the response driver can observe EOF as well.
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"GET http://upstream.test/empty HTTP/1.1\r\nHost: upstream.test\r\nConnection: close\r\n\r\n")
    .await
    .unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
    .await
    .expect("empty response should complete")
    .unwrap();
  assert!(
    response.starts_with(b"HTTP/1.1 204"),
    "{}",
    String::from_utf8_lossy(&response)
  );
  upstream_task.await.unwrap();
  stop_proxy(shutdown, server).await;
}

#[tokio::test]
async fn truncated_upstream_response_body_is_forwarded_as_a_stream_error() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let upstream_task = tokio::spawn(async move {
    let mut request = Vec::new();
    let mut buffer = [0; 256];
    loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0);
      request.extend_from_slice(&buffer[..n]);
      if request.windows(4).any(|window| window == b"\r\n\r\n") {
        break;
      }
    }
    upstream
      .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nshort")
      .await
      .unwrap();
    // Dropping the upstream stream produces EOF before the declared body length.
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"GET http://upstream.test/truncated HTTP/1.1\r\nHost: upstream.test\r\n\r\n")
    .await
    .unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
    .await
    .expect("truncated response should close the downstream stream")
    .unwrap();
  assert!(
    response.starts_with(b"HTTP/1.1 200"),
    "{}",
    String::from_utf8_lossy(&response)
  );
  assert!(response.ends_with(b"short"), "{}", String::from_utf8_lossy(&response));
  upstream_task.await.unwrap();
  stop_proxy(shutdown, server).await;
}

#[tokio::test]
async fn downstream_disconnect_aborts_the_upstream_response_driver() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let upstream_task = tokio::spawn(async move {
    let mut request = Vec::new();
    let mut buffer = [0; 1024];
    loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0, "proxy should send the request before waiting for response");
      request.extend_from_slice(&buffer[..n]);
      if request.windows(4).any(|window| window == b"\r\n\r\n") {
        break;
      }
    }
    upstream
      .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\nConnection: close\r\n\r\n")
      .await
      .unwrap();
    // A downstream disconnect may make this in-flight write fail with BrokenPipe;
    // that is the expected cancellation signal, not a test failure.
    let _ = upstream.write_all(&vec![b'R'; 64 * 1024]).await;
    let mut remaining = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), upstream.read_to_end(&mut remaining))
      .await
      .expect("dropping the downstream body should abort the upstream driver")
      .unwrap();
    assert!(remaining.is_empty());
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"GET http://upstream.test/stream HTTP/1.1\r\nHost: upstream.test\r\n\r\n")
    .await
    .unwrap();
  let headers = read_response_headers(&mut client).await;
  assert!(headers.starts_with(b"HTTP/1.1 200"));
  drop(client);
  upstream_task.await.unwrap();
  stop_proxy(shutdown, server).await;
}
