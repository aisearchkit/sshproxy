use super::*;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn copy_and_shutdown_without_timeline<R, W>(
  reader: &mut R,
  writer: &mut W,
  first_eof: &AtomicU8,
  direction: Direction,
  buffer_size: usize,
  byte_count: &AtomicU64,
) -> io::Result<u64>
where
  R: tokio::io::AsyncRead + Unpin,
  W: tokio::io::AsyncWrite + Unpin,
{
  let mut buffer = vec![0; buffer_size];
  let mut copied = 0_u64;
  loop {
    let n = reader.read(&mut buffer).await?;
    if n == 0 {
      let direction_code = match direction {
        Direction::ClientToUpstream => 1,
        Direction::UpstreamToClient => 2,
      };
      let _ = first_eof.compare_exchange(0, direction_code, Ordering::Relaxed, Ordering::Relaxed);
      break;
    }
    let mut offset = 0;
    while offset < n {
      let written = writer.write(&buffer[offset..n]).await?;
      if written == 0 {
        return Err(io::Error::new(
          io::ErrorKind::WriteZero,
          "tunnel writer returned zero bytes",
        ));
      }
      offset += written;
      copied = copied.saturating_add(written as u64);
      byte_count.fetch_add(written as u64, Ordering::Relaxed);
    }
  }
  writer.flush().await?;
  writer.shutdown().await?;
  Ok(copied)
}

async fn copy_bidirectional_without_timeline<C, U>(
  client: &mut C,
  upstream: &mut U,
  buffer_size: usize,
) -> io::Result<()>
where
  C: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
  U: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
  let client_to_upstream = AtomicU64::new(0);
  let upstream_to_client = AtomicU64::new(0);
  let first_eof = AtomicU8::new(0);
  let (mut client_reader, mut client_writer) = tokio::io::split(client);
  let (mut upstream_reader, mut upstream_writer) = tokio::io::split(upstream);
  tokio::try_join!(
    copy_and_shutdown_without_timeline(
      &mut client_reader,
      &mut upstream_writer,
      &first_eof,
      Direction::ClientToUpstream,
      buffer_size,
      &client_to_upstream,
    ),
    copy_and_shutdown_without_timeline(
      &mut upstream_reader,
      &mut client_writer,
      &first_eof,
      Direction::UpstreamToClient,
      buffer_size,
      &upstream_to_client,
    ),
  )?;
  Ok(())
}

async fn benchmark_endpoint(mut stream: tokio::net::TcpStream, payload: std::sync::Arc<Vec<u8>>) -> usize {
  let (mut reader, mut writer) = stream.split();
  let send = async {
    writer.write_all(&payload).await.unwrap();
    writer.shutdown().await.unwrap();
  };
  let receive = async {
    let mut received = Vec::with_capacity(payload.len());
    reader.read_to_end(&mut received).await.unwrap();
    assert_eq!(received.len(), payload.len());
    received.len()
  };
  let (_, received) = tokio::join!(send, receive);
  received
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "standalone release-mode throughput benchmark; run in separate processes"]
async fn standalone_tunnel_timeline_overhead_benchmark() {
  use std::sync::Arc;
  use std::time::Instant;
  use tokio::net::TcpListener;

  const CONCURRENCY: usize = 32;
  const PAYLOAD_BYTES: usize = 1024 * 1024;
  const ROUNDS: usize = 15;
  const WARMUP_ROUNDS: usize = 2;
  let payload = Arc::new(vec![0x5a; PAYLOAD_BYTES]);
  let mode = std::env::var("SSHPROXY_BENCH_MODE").unwrap_or_else(|_| "timeline_on".to_string());
  assert!(
    mode == "timeline_on" || mode == "timeline_off",
    "SSHPROXY_BENCH_MODE must be timeline_on or timeline_off"
  );
  let mut throughputs = Vec::new();
  let mut latencies = Vec::new();

  for round in 0..(ROUNDS + WARMUP_ROUNDS) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut tunnels = Vec::with_capacity(CONCURRENCY);
    for _ in 0..CONCURRENCY {
      let client = tokio::net::TcpStream::connect(address);
      let upstream = tokio::net::TcpStream::connect(address);
      let (client, upstream) = tokio::join!(client, upstream);
      let (client, upstream) = (client.unwrap(), upstream.unwrap());
      let (proxy_client, _) = listener.accept().await.unwrap();
      let (proxy_upstream, _) = listener.accept().await.unwrap();
      for stream in [&client, &upstream, &proxy_client, &proxy_upstream] {
        stream.set_nodelay(true).unwrap();
      }
      tunnels.push((client, upstream, proxy_client, proxy_upstream));
    }
    drop(listener);

    let started = Instant::now();
    let mut proxy_tasks = Vec::with_capacity(CONCURRENCY);
    let mut endpoint_tasks = Vec::with_capacity(CONCURRENCY * 2);
    for (client, upstream, mut proxy_client, mut proxy_upstream) in tunnels {
      let payload = Arc::clone(&payload);
      let tunnel_started = Instant::now();
      let mode = mode.clone();
      proxy_tasks.push(tokio::spawn(async move {
        if mode == "timeline_on" {
          copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 16 * 1024)
            .await
            .unwrap();
        } else {
          copy_bidirectional_without_timeline(&mut proxy_client, &mut proxy_upstream, 16 * 1024)
            .await
            .unwrap();
        }
        tunnel_started.elapsed()
      }));
      let client_payload = Arc::clone(&payload);
      endpoint_tasks.push(tokio::spawn(benchmark_endpoint(client, client_payload)));
      endpoint_tasks.push(tokio::spawn(benchmark_endpoint(upstream, payload)));
    }
    for task in endpoint_tasks {
      task.await.unwrap();
    }
    let mut round_latencies = Vec::with_capacity(CONCURRENCY);
    for task in proxy_tasks {
      round_latencies.push(task.await.unwrap());
    }
    let elapsed = started.elapsed();
    if round >= WARMUP_ROUNDS {
      latencies.extend(round_latencies);
      let mib = (CONCURRENCY * PAYLOAD_BYTES * 2) as f64 / (1024.0 * 1024.0);
      let throughput = mib / elapsed.as_secs_f64();
      throughputs.push(throughput);
      println!(
        "BENCH mode={mode} round={} throughput_mib_s={throughput:.2} elapsed_ms={:.2}",
        round - WARMUP_ROUNDS + 1,
        elapsed.as_secs_f64() * 1000.0
      );
    }
  }

  throughputs.sort_by(f64::total_cmp);
  latencies.sort();
  let percentile =
    |values: &[Duration], p: f64| values[((values.len() - 1) as f64 * p).ceil() as usize].as_secs_f64() * 1000.0;
  let median_throughput = throughputs[throughputs.len() / 2];
  println!(
    "BENCH_SUMMARY mode={mode} concurrency={CONCURRENCY} payload_bytes={PAYLOAD_BYTES} rounds={ROUNDS} throughput_median_mib_s={median_throughput:.2} tunnel_p50_ms={:.2} tunnel_p95_ms={:.2}",
    percentile(&latencies, 0.50),
    percentile(&latencies, 0.95),
  );
}
