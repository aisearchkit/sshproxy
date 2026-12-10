use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn identifies_upstream_eof_before_client_finishes_sending() {
  let (mut client, mut proxy_client) = tokio::io::duplex(128);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(128);

  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 32 * 1024).await });
  let client_task = tokio::spawn(async move {
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    client.shutdown().await.unwrap();
    response
  });
  let upstream_task = tokio::spawn(async move {
    upstream.write_all(b"partial-tls").await.unwrap();
    upstream.shutdown().await.unwrap();
  });

  let stats = proxy.await.unwrap().unwrap();
  assert_eq!(stats.first_eof, Direction::UpstreamToClient);
  assert_eq!(stats.upstream_to_client, 11);
  assert_eq!(client_task.await.unwrap(), b"partial-tls");
  upstream_task.await.unwrap();
}
#[tokio::test]
async fn upstream_eof_does_not_stop_later_client_uploads() {
  let (client, mut proxy_client) = tokio::io::duplex(1024);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(1024);
  let proxy = tokio::spawn(async move { super::copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  let client_task = tokio::spawn(async move {
    let (mut reader, mut writer) = tokio::io::split(client);
    let mut response = Vec::new();
    reader.read_to_end(&mut response).await.unwrap();
    let payload: Vec<u8> = (0..256 * 1024).map(|n| ((n * 19 + 7) % 251) as u8).collect();
    writer.write_all(&payload).await.unwrap();
    writer.shutdown().await.unwrap();
    (response, payload)
  });

  upstream.write_all(b"response-before-eof").await.unwrap();
  upstream.shutdown().await.unwrap();
  let mut request = Vec::new();
  upstream.read_to_end(&mut request).await.unwrap();

  let (response, payload) = tokio::time::timeout(Duration::from_secs(10), client_task)
    .await
    .expect("client must be able to upload after observing upstream EOF")
    .unwrap();
  let stats = tokio::time::timeout(Duration::from_secs(10), proxy)
    .await
    .expect("both directional copies must finish")
    .unwrap()
    .unwrap();

  assert_eq!(response, b"response-before-eof");
  assert_eq!(request, payload);
  assert_eq!(stats.client_to_upstream, payload.len() as u64);
  assert_eq!(stats.upstream_to_client, response.len() as u64);
  assert_eq!(stats.first_eof, super::Direction::UpstreamToClient);
}
