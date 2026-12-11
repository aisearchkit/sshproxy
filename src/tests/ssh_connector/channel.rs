use super::*;

mod pending_channel_tests {
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

  use super::PendingChannel;

  static CLEANUPS: AtomicUsize = AtomicUsize::new(0);

  struct FakeChannel;

  fn cleanup_fake_channel(_: FakeChannel, _metrics: Arc<crate::metrics::Metrics>) {
    CLEANUPS.fetch_add(1, Ordering::SeqCst);
  }

  #[tokio::test]
  async fn oneshot_handoff_cleans_up_only_when_the_caller_does_not_claim_the_channel() {
    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(
        FakeChannel,
        crate::metrics::Metrics::new(),
        cleanup_fake_channel
      ))
      .is_ok()
    );

    // The send succeeded, but the caller disconnected before polling the receiver.
    // Dropping the buffered value must still execute its channel cleanup action.
    drop(rx);
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 1);

    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(
        FakeChannel,
        crate::metrics::Metrics::new(),
        cleanup_fake_channel
      ))
      .is_ok()
    );
    let pending = rx.await.expect("channel result should arrive");
    let _channel = pending.take();
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 0);
  }
}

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

mod open_error_tests {
  use super::*;

  #[test]
  fn a_server_refusal_is_final_not_a_session_failure() {
    let err = classify_channel_open_error(russh::Error::ChannelOpenFailure(
      russh::ChannelOpenFailure::ConnectFailed,
    ));
    match err {
      OpenError::Rejected { reason, failure } => {
        assert_eq!(failure, russh::ChannelOpenFailure::ConnectFailed);
        assert!(reason.contains("unreachable"), "{reason}");
      }
      _ => panic!("ConnectFailed must be reported as a rejection, never as a lost session"),
    }
  }

  #[test]
  fn transport_errors_mean_the_session_is_gone_and_are_retryable() {
    for e in [russh::Error::SendError, russh::Error::Disconnect, russh::Error::HUP] {
      assert!(matches!(classify_channel_open_error(e), OpenError::SessionGone(_)));
    }
  }

  #[test]
  fn every_rejection_reason_has_a_plain_language_description() {
    use russh::ChannelOpenFailure as F;
    for failure in [
      F::ConnectFailed,
      F::AdministrativelyProhibited,
      F::ResourceShortage,
      F::UnknownChannelType,
      F::Other {
        code: 99,
        reason: "x".into(),
      },
    ] {
      assert!(!describe_open_failure(&failure).is_empty());
    }
  }
}

mod channel_open_metric_guard_tests {
  use super::*;

  #[test]
  fn dropping_unfinished_guard_balances_in_flight_as_error() {
    let metrics = crate::metrics::Metrics::new();
    {
      let _guard = ChannelOpenMetricGuard::new(metrics.clone());
    }
    let rendered = metrics.render();
    assert!(rendered.contains("sshproxy_ssh_channel_open_in_flight 0"), "{rendered}");
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_errors_total 1"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_duration_seconds_count 1"),
      "{rendered}"
    );
  }

  #[test]
  fn completing_guard_records_once_and_drop_does_not_double_count() {
    let metrics = crate::metrics::Metrics::new();
    {
      let mut guard = ChannelOpenMetricGuard::new(metrics.clone());
      guard.finish(Duration::from_millis(7), ChannelOpenOutcome::Confirmed);
    }
    let rendered = metrics.render();
    assert!(rendered.contains("sshproxy_ssh_channel_open_in_flight 0"), "{rendered}");
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_confirmed_total 1"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_errors_total 0"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_duration_seconds_count 1"),
      "{rendered}"
    );
  }
}
