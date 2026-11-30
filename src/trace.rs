//! Per-request correlation context shared across proxy and SSH connector tasks.
//!
//! The ID is process-wide (unlike the protocol-local accept counters), so a single
//! value can be followed across HTTP and SOCKS5, channel-open, and tunnel events.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

static NEXT_TRACE_ID: AtomicU64 = AtomicU64::new(1);

tokio::task_local! {
  static CURRENT: TraceContext;
}

#[derive(Clone, Copy, Debug)]
pub struct TraceContext {
  pub id: u64,
  pub started_at: Instant,
}

impl TraceContext {
  pub fn new() -> Self {
    Self {
      id: NEXT_TRACE_ID.fetch_add(1, Ordering::Relaxed),
      started_at: Instant::now(),
    }
  }
}

pub async fn scope<F: std::future::Future>(context: TraceContext, future: F) -> F::Output {
  CURRENT.scope(context, future).await
}

pub fn current() -> Option<TraceContext> {
  CURRENT.try_with(|context| *context).ok()
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn scoped_trace_is_visible_to_nested_async_calls_and_restored_afterward() {
    assert!(current().is_none());
    let context = TraceContext::new();
    let id = context.id;
    scope(context, async move {
      assert_eq!(current().map(|value| value.id), Some(id));
      tokio::task::yield_now().await;
      assert_eq!(current().map(|value| value.id), Some(id));
    })
    .await;
    assert!(current().is_none());
  }

  #[test]
  fn trace_ids_are_process_wide_and_monotonic() {
    let first = TraceContext::new().id;
    let second = TraceContext::new().id;
    assert!(second > first);
  }
}
