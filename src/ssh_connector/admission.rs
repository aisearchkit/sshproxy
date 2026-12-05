use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{RwLock, RwLockReadGuard, watch};

/// Serializes tunnel setup admission against shutdown. A read guard is held for the
/// complete channel-open/recovery operation; closing flips the flag and broadcasts
/// cancellation before waiting for every admitted operation to leave. Readers queued
/// behind the writer observe the closed flag and cannot start another SSH channel-open.
pub(super) struct TunnelAdmission {
  closed: AtomicBool,
  closed_tx: watch::Sender<bool>,
  gate: RwLock<()>,
}

impl TunnelAdmission {
  pub(super) fn new() -> Self {
    let (closed_tx, _) = watch::channel(false);
    Self {
      closed: AtomicBool::new(false),
      closed_tx,
      gate: RwLock::new(()),
    }
  }

  pub(super) async fn enter(&self) -> Option<(RwLockReadGuard<'_, ()>, watch::Receiver<bool>)> {
    let guard = self.gate.read().await;
    // Subscribe before checking the flag. If shutdown starts between these two
    // operations, the receiver observes the watch version change; subscribing after
    // the check would miss that notification and could hold this read guard forever.
    let closed_rx = self.closed_tx.subscribe();
    if self.closed.load(Ordering::Acquire) {
      return None;
    }
    Some((guard, closed_rx))
  }

  pub(super) fn begin_close(&self) {
    self.closed.store(true, Ordering::Release);
    let _ = self.closed_tx.send(true);
  }

  pub(super) async fn wait_for_inflight(&self) {
    let _exclusive = self.gate.write().await;
  }

  #[cfg(test)]
  pub(super) async fn close(&self) {
    self.begin_close();
    self.wait_for_inflight().await;
  }

  #[cfg(test)]
  pub(super) fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::time::Duration;

  #[tokio::test]
  async fn shutdown_between_subscription_and_flag_check_is_observed() {
    let admission = TunnelAdmission::new();
    let _guard = admission.gate.read().await;

    // Mirror the critical ordering in enter(): subscribe first, then read the
    // atomic flag. A close in this window is therefore both visible in the flag
    // and retained as a watch version change for the admitted operation.
    let mut closed_rx = admission.closed_tx.subscribe();
    admission.begin_close();
    assert!(admission.closed.load(Ordering::Acquire));
    tokio::time::timeout(Duration::from_secs(1), closed_rx.changed())
      .await
      .expect("shutdown notification must not be lost")
      .expect("shutdown sender remains alive");
    assert!(*closed_rx.borrow());
  }

  #[tokio::test]
  async fn closing_cancels_admitted_setup_and_rejects_later_entries() {
    let admission = std::sync::Arc::new(TunnelAdmission::new());
    let (active, mut closed_rx) = admission.enter().await.expect("initial admission");
    let closing = admission.clone();
    let close_task = tokio::spawn(async move { closing.close().await });

    tokio::time::timeout(Duration::from_secs(1), async {
      while !admission.is_closed() {
        tokio::task::yield_now().await;
      }
    })
    .await
    .expect("shutdown flag should become visible before waiting for active setup");

    assert!(closed_rx.changed().await.is_ok());
    assert!(*closed_rx.borrow(), "admitted setup must receive cancellation");
    let later_admission = admission.clone();
    let later_task = tokio::spawn(async move { later_admission.enter().await.is_none() });
    tokio::task::yield_now().await;
    assert!(!close_task.is_finished(), "close must wait for the admitted setup");
    assert!(
      !later_task.is_finished(),
      "later readers queue behind the shutdown barrier"
    );
    drop(active);
    tokio::time::timeout(Duration::from_secs(1), close_task)
      .await
      .expect("close should finish after admitted setup exits")
      .unwrap();
    assert!(
      tokio::time::timeout(Duration::from_secs(1), later_task)
        .await
        .expect("queued admission should resume after the barrier")
        .unwrap()
    );
  }
}
