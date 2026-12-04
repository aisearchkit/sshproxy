use super::*;

#[cfg(test)]
mod open_error_tests {
  use super::*;

  #[test]
  fn a_server_refusal_is_final_not_a_session_failure() {
    let err = classify_channel_open_error(russh::Error::ChannelOpenFailure(
      russh::ChannelOpenFailure::ConnectFailed,
    ));
    match err {
      OpenError::Rejected(reason) => assert!(reason.contains("unreachable"), "{reason}"),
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

#[cfg(test)]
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

#[cfg(test)]
mod tunnel_stream_tests {
  use super::*;
  use tokio::io::AsyncWriteExt;

  /// A transport whose `shutdown` always fails, like a channel of an SSH session that
  /// is already gone.
  struct BrokenOnShutdown;

  impl AsyncWrite for BrokenOnShutdown {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
      Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
      Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
      Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
  }

  impl AsyncRead for BrokenOnShutdown {
    fn poll_read(self: Pin<&mut Self>, _: &mut Context<'_>, _: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
      Poll::Ready(Ok(()))
    }
  }

  #[tokio::test]
  async fn closing_a_dead_tunnel_is_not_an_error() {
    // Without the wrapper russh would skip `Handler::disconnected` on this error.
    assert!(BrokenOnShutdown.shutdown().await.is_err());
    assert!(TunnelStream(BrokenOnShutdown).shutdown().await.is_ok());
  }
}
