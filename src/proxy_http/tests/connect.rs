use super::support::{TestConnector, send_connect_and_read_headers, start_proxy, stop_proxy};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn connect_upstream_failure_is_returned_as_an_http_gateway_timeout() {
  let connector = Arc::new(TestConnector::failing(ConnectError::OpenTimeout {
    waited: Duration::from_secs(1),
  }));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let mut client = TcpStream::connect(addr).await.unwrap();
  let headers = send_connect_and_read_headers(&mut client).await;
  assert!(headers.starts_with("HTTP/1.1 504"), "{headers}");
  drop(client);
  stop_proxy(shutdown, server).await;
}

#[tokio::test]
async fn client_disconnect_after_connect_closes_the_upstream_write_side() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let trace_ids = connector.trace_ids.clone();
  let (addr, shutdown, server) = start_proxy(connector).await;
  let mut client = TcpStream::connect(addr).await.unwrap();
  let headers = send_connect_and_read_headers(&mut client).await;
  assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
  {
    let observed = trace_ids.lock().unwrap();
    assert_eq!(observed.len(), 1);
    assert!(
      observed[0].is_some(),
      "proxy request trace must reach Connector::connect"
    );
  }

  drop(client);
  let mut unexpected = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), upstream.read_to_end(&mut unexpected))
    .await
    .expect("client disconnect should propagate EOF to upstream")
    .unwrap();
  assert!(unexpected.is_empty());
  // The client half-close must not destroy the upstream-to-client direction.
  // Close the upstream write side too so the tunnel can finish cleanly.
  upstream.shutdown().await.unwrap();
  stop_proxy(shutdown, server).await;
}

#[tokio::test]
async fn connect_tunnel_preserves_full_duplex_payloads_and_both_half_closes() {
  let (proxy_stream, upstream) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let (addr, shutdown, server) = start_proxy(connector).await;
  let mut client = TcpStream::connect(addr).await.unwrap();
  let headers = send_connect_and_read_headers(&mut client).await;
  assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");

  let client_payload = vec![0x35; 48 * 1024];
  let upstream_payload = vec![0xa7; 40 * 1024];
  let (mut client_read, mut client_write) = tokio::io::split(client);
  let (mut upstream_read, mut upstream_write) = tokio::io::split(upstream);

  tokio::time::timeout(Duration::from_secs(5), async {
    let (client_send, upstream_send) = tokio::join!(
      async {
        client_write.write_all(&client_payload).await.unwrap();
        client_write.shutdown().await.unwrap();
      },
      async {
        upstream_write.write_all(&upstream_payload).await.unwrap();
        upstream_write.shutdown().await.unwrap();
      }
    );
    (client_send, upstream_send)
  })
  .await
  .expect("both tunnel directions should accept data under backpressure");

  let (client_received, upstream_received) = tokio::time::timeout(Duration::from_secs(5), async {
    tokio::join!(
      async {
        let mut received = Vec::new();
        client_read.read_to_end(&mut received).await.unwrap();
        received
      },
      async {
        let mut received = Vec::new();
        upstream_read.read_to_end(&mut received).await.unwrap();
        received
      }
    )
  })
  .await
  .expect("both half-closes should propagate without deadlock");

  assert_eq!(client_received, upstream_payload);
  assert_eq!(upstream_received, client_payload);
  stop_proxy(shutdown, server).await;
}
