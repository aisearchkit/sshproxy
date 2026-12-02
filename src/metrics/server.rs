use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Request, Response, body};
use hyper_util::rt::tokio::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use super::Metrics;

pub async fn serve(listener: TcpListener, metrics: Arc<Metrics>, mut shutdown: watch::Receiver<bool>) {
  let connection_limit = Arc::new(Semaphore::new(32));
  let mut accept_backoff = Duration::from_millis(10);
  let mut tasks = JoinSet::new();
  loop {
    let accepted = tokio::select! {
      biased;
      changed = shutdown.changed() => {
        if changed.is_err() || *shutdown.borrow() { break; }
        continue;
      }
      Some(result) = tasks.join_next(), if !tasks.is_empty() => {
        if let Err(error) = result { log::error!("metrics connection task failed: {error}"); }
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
            Err(_) => { drop(stream); break; }
          }
        };
        log::debug!("metrics: accepted connection from {src}");
        let metrics = metrics.clone();
        let task_shutdown = shutdown.clone();
        tasks.spawn(async move {
          let _permit = permit;
          let service = service_fn(move |req: Request<body::Incoming>| {
            let metrics = metrics.clone();
            async move {
              let response = match (req.method(), req.uri().path()) {
                (&hyper::Method::GET, "/healthz") => Response::builder()
                  .status(hyper::StatusCode::OK)
                  .header("Content-Type", "text/plain; charset=utf-8")
                  .body(Full::new(Bytes::from_static(b"ok\n")))
                  .unwrap(),
                (&hyper::Method::GET, "/readyz") => {
                  if metrics.snapshot().ssh_up {
                    Response::builder()
                      .status(hyper::StatusCode::OK)
                      .header("Content-Type", "text/plain; charset=utf-8")
                      .body(Full::new(Bytes::from_static(b"ready\n")))
                      .unwrap()
                  } else {
                    Response::builder()
                      .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
                      .header("Content-Type", "text/plain; charset=utf-8")
                      .body(Full::new(Bytes::from_static(b"SSH session unavailable\n")))
                      .unwrap()
                  }
                }
                (&hyper::Method::GET, "/metrics") => Response::builder()
                  .status(hyper::StatusCode::OK)
                  .header("Content-Type", "text/plain; version=0.0.4")
                  .body(Full::new(Bytes::from(metrics.render())))
                  .unwrap(),
                (&hyper::Method::GET, _) => Response::builder()
                  .status(hyper::StatusCode::NOT_FOUND)
                  .body(Full::new(Bytes::from_static(b"not found\n")))
                  .unwrap(),
                _ => Response::builder()
                  .status(hyper::StatusCode::METHOD_NOT_ALLOWED)
                  .header("Allow", "GET")
                  .body(Full::new(Bytes::from_static(b"method not allowed\n")))
                  .unwrap(),
              };
              Ok::<_, hyper::Error>(response)
            }
          });
          let mut builder = Builder::new();
          builder
            .timer(hyper_util::rt::TokioTimer::new())
            .header_read_timeout(Duration::from_secs(10))
            .max_headers(50)
            .max_header_size(16 * 1024);
          let mut connection_shutdown = task_shutdown;
          let mut connection = Box::pin(builder.serve_connection(TokioIo::new(stream), service));
          let result = loop {
            // Cloning a watch receiver observes the current version. Check the value
            // before awaiting `changed()` so a signal racing with accept is not missed.
            if *connection_shutdown.borrow() {
              connection.as_mut().graceful_shutdown();
              break connection.await;
            }
            tokio::select! {
              biased;
              result = &mut connection => break result,
              changed = connection_shutdown.changed() => {
                if changed.is_err() || *connection_shutdown.borrow() {
                  connection.as_mut().graceful_shutdown();
                  break connection.await;
                }
              }
            }
          };
          if let Err(e) = result {
            log::debug!("metrics: connection failed: {e}");
          }
        });
      }
      Err(e) => {
        log::error!(
          "metrics: failed to accept incoming connection: {e}; retrying in {}ms",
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
  // Stop accepting immediately; existing connection tasks are drained below.
  drop(listener);
  while let Some(result) = tasks.join_next().await {
    if let Err(error) = result {
      log::error!("metrics connection task failed during shutdown: {error}");
    }
  }
}
