//! Shared lifecycle for the HTTP and SOCKS5 TCP listeners.
//!
//! Protocol handlers own their connection semantics; this module owns only accept,
//! aggregate admission, task supervision, retry backoff, and listener shutdown.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;

pub async fn serve<F, Fut>(
  listener: TcpListener,
  mut shutdown: watch::Receiver<bool>,
  connection_limit: Arc<Semaphore>,
  protocol: &'static str,
  force_cancel: tokio_util::sync::CancellationToken,
  mut on_connection: F,
) where
  F: FnMut(TcpStream, SocketAddr, OwnedSemaphorePermit, tokio_util::sync::CancellationToken) -> Fut + Send + 'static,
  Fut: Future<Output = ()> + Send + 'static,
{
  let mut accept_backoff = Duration::from_millis(10);
  let mut tasks = JoinSet::new();

  loop {
    // A receiver cloned after the sender changed does not report that past change
    // through changed(); inspect the current value before waiting or accepting.
    if *shutdown.borrow() {
      break;
    }
    let accepted = tokio::select! {
      biased;
      changed = shutdown.changed() => {
        if changed.is_err() || *shutdown.borrow() { break; }
        continue;
      }
      Some(result) = tasks.join_next(), if !tasks.is_empty() => {
        if let Err(error) = result {
          log::error!("{protocol} connection task failed: {error}");
        }
        continue;
      }
      result = listener.accept() => result,
    };

    match accepted {
      Ok((stream, src)) => {
        accept_backoff = Duration::from_millis(10);
        let permit = tokio::select! {
          biased;
          changed = shutdown.changed() => {
            let _ = changed;
            drop(stream);
            break;
          }
          permit = connection_limit.clone().acquire_owned() => match permit {
            Ok(permit) => permit,
            Err(_) => {
              drop(stream);
              break;
            }
          }
        };
        let connection = on_connection(stream, src, permit, force_cancel.clone());
        tasks.spawn(connection);
      }
      Err(error) => {
        log::error!(
          "Failed to accept incoming {protocol} connection: {error}; retrying in {}ms",
          accept_backoff.as_millis()
        );
        tokio::select! {
          _ = shutdown.changed() => break,
          _ = tokio::time::sleep(accept_backoff) => {},
        }
        accept_backoff = accept_backoff.saturating_mul(2).min(Duration::from_secs(1));
      }
    }
  }

  // Stop accepting immediately; already accepted connection tasks are drained below.
  drop(listener);
  while let Some(result) = tasks.join_next().await {
    if let Err(error) = result {
      log::error!("{protocol} connection task failed during shutdown: {error}");
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[tokio::test]
  async fn shutdown_stops_accepting_and_drains_accepted_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let completed = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let task_completed = completed.clone();
    let task_started = started.clone();
    let server = tokio::spawn(serve(
      listener,
      shutdown_rx,
      Arc::new(Semaphore::new(4)),
      "test",
      tokio_util::sync::CancellationToken::new(),
      move |_stream, _src, permit, _cancel| {
        let completed = task_completed.clone();
        let started = task_started.clone();
        async move {
          let _permit = permit;
          started.fetch_add(1, Ordering::Relaxed);
          tokio::time::sleep(Duration::from_millis(50)).await;
          completed.fetch_add(1, Ordering::Relaxed);
        }
      },
    ));

    let _client = tokio::net::TcpStream::connect(address).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
      while started.load(Ordering::Relaxed) == 0 {
        tokio::task::yield_now().await;
      }
    })
    .await
    .expect("accepted connection should start");

    // Signal while the accepted task is still active; the listener must await it.
    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(1), server)
      .await
      .expect("listener should stop after draining")
      .unwrap();
    assert_eq!(completed.load(Ordering::Relaxed), 1);
  }

  #[tokio::test]
  async fn already_signaled_shutdown_does_not_accept_new_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    shutdown_tx.send(true).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let task_accepted = accepted.clone();
    let server = tokio::spawn(serve(
      listener,
      shutdown_rx,
      Arc::new(Semaphore::new(1)),
      "test",
      tokio_util::sync::CancellationToken::new(),
      move |_stream, _src, _permit, _cancel| {
        let accepted = task_accepted.clone();
        async move {
          accepted.fetch_add(1, Ordering::Relaxed);
        }
      },
    ));

    tokio::time::timeout(Duration::from_secs(1), server)
      .await
      .expect("already-signaled listener should stop immediately")
      .unwrap();
    assert_eq!(accepted.load(Ordering::Relaxed), 0);
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
  }

  #[tokio::test]
  async fn connection_limit_is_acquired_before_dispatch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(serve(
      listener,
      shutdown_rx,
      Arc::new(Semaphore::new(1)),
      "test",
      tokio_util::sync::CancellationToken::new(),
      move |_stream, _src, permit, _cancel| {
        let started = started_tx.clone();
        async move {
          let _permit = permit;
          let _ = started.send(());
          tokio::time::sleep(Duration::from_millis(80)).await;
        }
      },
    ));

    let _first = tokio::net::TcpStream::connect(address).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
      .await
      .unwrap()
      .unwrap();
    let _second = tokio::net::TcpStream::connect(address).await.unwrap();
    // The second socket is accepted by the kernel but must not be dispatched while
    // the only permit is held by the first connection task.
    assert!(
      tokio::time::timeout(Duration::from_millis(20), started_rx.recv())
        .await
        .is_err()
    );

    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(1), server)
      .await
      .expect("listener should stop")
      .unwrap();
  }
}
