use super::*;

#[cfg(test)]
mod pending_channel_tests {
  use std::sync::atomic::{AtomicUsize, Ordering};

  use super::PendingChannel;

  static CLEANUPS: AtomicUsize = AtomicUsize::new(0);

  struct FakeChannel;

  fn cleanup_fake_channel(_: FakeChannel) {
    CLEANUPS.fetch_add(1, Ordering::SeqCst);
  }

  #[tokio::test]
  async fn oneshot_handoff_cleans_up_only_when_the_caller_does_not_claim_the_channel() {
    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(FakeChannel, cleanup_fake_channel))
        .is_ok()
    );

    // The send succeeded, but the caller disconnected before polling the receiver.
    // Dropping the buffered value must still execute its channel cleanup action.
    drop(rx);
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 1);

    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(FakeChannel, cleanup_fake_channel))
        .is_ok()
    );
    let pending = rx.await.expect("channel result should arrive");
    let _channel = pending.take();
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 0);
  }
}

#[cfg(test)]
mod open_task_supervision_tests {
  use super::*;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[tokio::test]
  async fn panic_triggers_fail_closed_callback_exactly_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(async { panic!("injected channel-open task panic") });
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn normal_completion_does_not_trigger_fail_closed_callback() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(async { 42_u8 });
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(!panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn panic_completion_is_not_reported_until_fail_closed_action_finishes() {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async { panic!("injected channel-open task panic") });
    let watcher = tokio::spawn(async move {
      supervise_open_task(task, || async {
        tokio::task::yield_now().await;
        let _ = done_tx.send(());
      })
      .await
    });

    done_rx.await.expect("fail-closed callback must run before completion");
    assert!(watcher.await.unwrap());
  }

  #[tokio::test]
  async fn task_cancellation_does_not_trigger_fail_closed_callback() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(!panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }
}
