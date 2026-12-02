use super::*;
use crate::metrics::ChannelOpenOutcome;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite};

#[cfg(test)]
mod build_preferred_tests {
  use super::*;

  #[test]
  fn defaults_to_russh_defaults_when_nothing_is_configured() {
    let preferred = build_preferred(false, &None, &None).unwrap();
    assert_eq!(preferred.cipher, russh::Preferred::DEFAULT.cipher);
    assert_eq!(preferred.kex, russh::Preferred::DEFAULT.kex);
    // Compression off by default means "none" stays first, i.e. never actually
    // negotiated unless the server refuses everything else -- this is what makes
    // `compression: false` a real no-op rather than a config field that lies.
    assert_eq!(preferred.compression.first(), Some(&russh::compression::NONE));
  }

  #[test]
  fn enabling_compression_prefers_zlib_over_none() {
    let preferred = build_preferred(true, &None, &None).unwrap();
    assert_eq!(preferred.compression.first(), Some(&russh::compression::ZLIB));
    assert!(preferred.compression.contains(&russh::compression::NONE));
  }

  #[test]
  fn accepts_a_valid_custom_cipher_list_in_the_given_order() {
    let ciphers = vec![
      "aes256-gcm@openssh.com".to_owned(),
      "chacha20-poly1305@openssh.com".to_owned(),
    ];
    let preferred = build_preferred(false, &Some(ciphers), &None).unwrap();
    assert_eq!(
      preferred.cipher.as_ref(),
      &[russh::cipher::AES_256_GCM, russh::cipher::CHACHA20_POLY1305]
    );
  }

  #[test]
  fn rejects_empty_cipher_and_kex_lists() {
    assert!(build_preferred(false, &Some(Vec::new()), &None).is_err());
    assert!(build_preferred(false, &None, &Some(Vec::new())).is_err());
  }

  #[test]
  fn rejects_an_unknown_cipher_name_instead_of_silently_dropping_it() {
    let err = build_preferred(false, &Some(vec!["not-a-real-cipher".to_owned()]), &None).unwrap_err();
    assert!(
      err.contains("not-a-real-cipher"),
      "error should name the bad value: {err}"
    );
  }

  #[test]
  fn rejects_an_unknown_kex_name() {
    let err = build_preferred(false, &None, &Some(vec!["not-a-real-kex".to_owned()])).unwrap_err();
    assert!(err.contains("not-a-real-kex"), "error should name the bad value: {err}");
  }
}

#[cfg(test)]
mod host_key_pin_tests {
  use super::*;

  #[test]
  fn host_key_pin_ignores_openssh_comments_but_compares_key_material() {
    let key_a = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPX44Jg56bA4tMTLGPQfJZz/dwdVMXtAyhKzb9n5YgLT";
    let key_b = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEEH+gbj9XVeJMzmxNO2P5c74ZdG8Z4M5RthLw/dO8Mc";
    let pinned = PublicKey::from_openssh(&format!("{key_a} provisioned-on-host-a")).unwrap();
    let presented_same = PublicKey::from_openssh(&format!("{key_a} sshd-host-key")).unwrap();
    let presented_different = PublicKey::from_openssh(&format!("{key_b} sshd-host-key")).unwrap();

    assert!(matches_pinned_host_key(&presented_same, &pinned));
    assert!(!matches_pinned_host_key(&presented_different, &pinned));
  }
}

#[cfg(test)]
mod poison_cooldown_tests {
  use super::*;

  #[test]
  fn first_offense_gets_the_minimum_cooldown() {
    assert_eq!(next_poison_cooldown(None, Instant::now()), POISON_COOLDOWN_MIN);
  }

  #[test]
  fn reoffending_soon_after_escalates() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + Duration::from_secs(1);
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MIN, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MIN.mul_f32(2.0));
  }

  #[test]
  fn escalation_is_capped() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + Duration::from_secs(1);
    // Already at the ceiling -- reoffending again must not exceed it.
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MAX, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MAX);
  }

  #[test]
  fn a_recurring_offender_eventually_exceeds_any_fixed_recurrence_interval() {
    // Simulates exactly the reported scenario: a destination that gets requested
    // like clockwork every 5 minutes, forever. A flat cooldown shorter than that
    // never suppresses it; escalation must eventually catch up and overtake it.
    let recurrence_interval = Duration::from_secs(5 * 60);
    let mut last_poisoned_at = Instant::now();
    let mut cooldown = next_poison_cooldown(None, last_poisoned_at);
    for _ in 0..20 {
      if cooldown >= recurrence_interval {
        return; // caught up -- this offender would now be poisoned continuously.
      }
      let now = last_poisoned_at + recurrence_interval;
      cooldown = next_poison_cooldown(Some((cooldown, last_poisoned_at)), now);
      last_poisoned_at = now;
    }
    panic!("cooldown never caught up to a fixed {recurrence_interval:?} recurrence interval");
  }

  #[test]
  fn going_quiet_for_a_long_time_resets_back_to_the_minimum() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + POISON_QUIET_RESET + Duration::from_secs(1);
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MAX, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MIN);
  }
}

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
mod pending_open_tests {
  use super::super::pending::PendingOpenWaitGuard;
  use super::*;
  use crate::inet_addr::HostAddr;

  fn dst(name: &str) -> InetAddr {
    InetAddr {
      host: HostAddr::Name(name.to_owned()),
      port: 443,
    }
  }

  #[test]
  fn healthy_destinations_are_never_limited() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let slots: Vec<_> = (0..20).map(|_| pending.acquire(1, &a).expect("allowed")).collect();
    drop(slots);
    assert!(pending.state.lock().unwrap().map.is_empty());
  }

  #[test]
  fn outstanding_open_requests_allow_2048_burst_and_remain_globally_bounded() {
    let pending = Arc::new(PendingOpens::default());
    let mut slots = Vec::new();
    for index in 0..MAX_PENDING_OPEN_REQUESTS {
      let dst = dst(&format!("host-{index}.example"));
      slots.push(pending.acquire(1, &dst).expect("capacity should remain available"));
    }
    assert_eq!(pending.state.lock().unwrap().total_in_flight, MAX_PENDING_OPEN_REQUESTS);
    assert!(matches!(
      pending.acquire(1, &dst("one-more.example")),
      Err(ConnectError::CapacityExceeded {
        max_pending: MAX_PENDING_OPEN_REQUESTS
      })
    ));
    slots.pop();
    assert!(pending.acquire(1, &dst("one-more.example")).is_ok());
  }

  #[test]
  fn a_timed_out_destination_gets_one_probe_at_a_time_until_the_server_answers() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let first = pending.acquire(1, &a).unwrap();
    pending.mark_timed_out(1, first.attempt_id, &a);
    assert_eq!(pending.acquire(1, &a).err(), Some(ConnectError::Suspended));
    // Other destinations are unaffected.
    assert!(pending.acquire(1, &dst("b.example")).is_ok());
    pending.mark_answered(1, first.attempt_id, &a);
    let second = pending.acquire(1, &a).expect("answered, so allowed again");
    drop((first, second));
  }

  #[test]
  fn pending_state_is_isolated_between_session_generations() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("same-destination.example");

    let old_generation = pending.acquire(7, &dst).unwrap();
    let old_wait = PendingOpenWaitGuard::new(
      old_generation.pending.clone(),
      7,
      old_generation.attempt_id,
      dst.clone(),
    );
    drop(old_wait); // The old caller times out, but its detached russh task still owns the slot.
    assert_eq!(pending.acquire(7, &dst).err(), Some(ConnectError::Suspended));

    // A replacement SSH session may open the same destination immediately; the old
    // generation's unanswered request is not evidence that this new session is stuck.
    let new_generation = pending.acquire(8, &dst).expect("new generation is independent");
    assert_eq!(pending.in_flight_for(7, &dst), 1);
    assert_eq!(pending.in_flight_for(8, &dst), 1);

    // A late answer from the old session must not clear or otherwise mutate the new
    // generation's state.
    pending.mark_answered(7, old_generation.attempt_id, &dst);
    assert_eq!(pending.in_flight_for(8, &dst), 1);
    drop(old_generation);
    drop(new_generation);
    assert!(pending.state.lock().unwrap().map.is_empty());
  }

  #[test]
  fn late_timeout_guard_cannot_resuspend_an_already_answered_attempt() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("answered-race.example");
    let slot = pending.acquire(4, &dst).unwrap();
    let wait = PendingOpenWaitGuard::new(
      slot.pending.clone(),
      slot.generation_id,
      slot.attempt_id,
      slot.dst.clone(),
    );

    // The server response wins the race and is recorded before the caller's timeout
    // future is dropped. Answered is terminal; the late guard must not re-poison it.
    pending.mark_answered(4, slot.attempt_id, &dst);
    drop(wait);
    assert!(pending.acquire(4, &dst).is_ok());
    drop(slot);
  }

  #[test]
  fn stale_timeout_guard_cannot_suspend_a_replacement_attempt() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("reused-destination.example");
    let old_slot = pending.acquire(3, &dst).unwrap();
    let old_guard = PendingOpenWaitGuard::new(
      old_slot.pending.clone(),
      old_slot.generation_id,
      old_slot.attempt_id,
      old_slot.dst.clone(),
    );

    // Simulate pre-enqueue cancellation/session cleanup releasing the old attempt
    // just before the caller's timeout guard is dropped on another runtime worker.
    drop(old_slot);
    let replacement = pending.acquire(3, &dst).expect("old slot was released");
    drop(old_guard);

    assert_eq!(pending.in_flight_for(3, &dst), 1);
    assert!(
      pending.acquire(3, &dst).is_ok(),
      "stale guard must not poison new attempt"
    );
    drop(replacement);
  }

  #[test]
  fn caller_cancellation_marks_the_outstanding_destination_as_suspended() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("cancelled.example");
    let slot = pending.acquire(1, &dst).unwrap();
    let guard = PendingOpenWaitGuard::new(
      slot.pending.clone(),
      slot.generation_id,
      slot.attempt_id,
      slot.dst.clone(),
    );

    // Dropping the caller's wait future is equivalent to dropping this guard.
    drop(guard);
    assert!(matches!(pending.acquire(1, &dst), Err(ConnectError::Suspended)));

    // The detached SSH open task still owns its slot and clears the block when the
    // server eventually answers, even though the original caller is gone.
    pending.mark_answered(1, slot.attempt_id, &dst);
    drop(slot);
    let next = pending.acquire(1, &dst).unwrap();
    drop(next);
  }

  #[test]
  fn completed_channel_open_wait_does_not_leave_a_suspension_marker() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("completed.example");
    let slot = pending.acquire(1, &dst).unwrap();
    let mut guard = PendingOpenWaitGuard::new(
      slot.pending.clone(),
      slot.generation_id,
      slot.attempt_id,
      slot.dst.clone(),
    );
    guard.complete();
    drop(guard);

    let concurrent = pending.acquire(1, &dst).unwrap();
    drop(concurrent);
    drop(slot);
  }

  #[test]
  fn one_late_answer_does_not_unblock_other_timed_out_opens() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let first = pending.acquire(1, &a).unwrap();
    let second = pending.acquire(1, &a).unwrap();

    pending.mark_timed_out(1, first.attempt_id, &a);
    pending.mark_timed_out(1, second.attempt_id, &a);
    assert_eq!(pending.acquire(1, &a).err(), Some(ConnectError::Suspended));

    // The first remote connect completes, but the second timed-out attempt remains.
    pending.mark_answered(1, first.attempt_id, &a);
    drop(first);
    assert_eq!(pending.acquire(1, &a).err(), Some(ConnectError::Suspended));

    // Only the final outstanding timed-out open's answer releases the destination.
    pending.mark_answered(1, second.attempt_id, &a);
    drop(second);
    assert!(pending.acquire(1, &a).is_ok());
  }

  #[test]
  fn an_unanswered_request_that_ends_without_an_answer_frees_the_destination() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let slot = pending.acquire(1, &a).unwrap();
    pending.mark_timed_out(1, slot.attempt_id, &a);
    drop(slot); // e.g. the SSH session died: nothing is pending any more
    assert!(pending.acquire(1, &a).is_ok());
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

#[cfg(test)]
mod poison_probe_guard_tests {
  use super::*;
  use crate::inet_addr::HostAddr;

  fn destination() -> InetAddr {
    InetAddr {
      host: HostAddr::Name("recovering.example".to_owned()),
      port: 443,
    }
  }

  fn record(token: Option<Arc<()>>) -> PoisonRecord {
    let now = Instant::now();
    PoisonRecord {
      until: now + POISON_COOLDOWN_MIN,
      cooldown: POISON_COOLDOWN_MIN,
      last_poisoned_at: now,
      last_probe_at: Some(now),
      probe_token: token,
    }
  }

  #[test]
  fn cancellation_releases_the_probe_slot() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    drop(PoisonProbeGuard::new(destinations.clone(), dst.clone(), token));

    let state = destinations.lock().unwrap();
    let record = state.get(&dst).expect("poison record must remain");
    assert!(record.probe_token.is_none(), "cancelled probe must release its slot");
  }

  #[test]
  fn successful_probe_clears_only_its_poison_record() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    PoisonProbeGuard::new(destinations.clone(), dst.clone(), token).complete(true);

    assert!(!destinations.lock().unwrap().contains_key(&dst));
  }

  #[test]
  fn failed_probe_releases_slot_but_keeps_cooldown() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    PoisonProbeGuard::new(destinations.clone(), dst.clone(), token).complete(false);

    let state = destinations.lock().unwrap();
    let record = state.get(&dst).expect("failed probe must keep poison record");
    assert!(record.probe_token.is_none());
    assert!(record.until > Instant::now());
  }

  #[test]
  fn cancelled_old_probe_cannot_release_a_newer_probe_slot() {
    let dst = destination();
    let old_token = Arc::new(());
    let new_token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(
      dst.clone(),
      record(Some(old_token.clone())),
    )])));
    let old_guard = PoisonProbeGuard::new(destinations.clone(), dst.clone(), old_token);

    // A concurrent re-poisoning/re-probe replaces the record's identity. The old
    // future may be cancelled later, but must not unlock the newer probe.
    destinations
      .lock()
      .unwrap()
      .insert(dst.clone(), record(Some(new_token.clone())));
    drop(old_guard);

    let state = destinations.lock().unwrap();
    let current = state.get(&dst).expect("replacement poison record must remain");
    assert!(
      current
        .probe_token
        .as_ref()
        .is_some_and(|token| Arc::ptr_eq(token, &new_token))
    );
  }
}

#[cfg(test)]
mod timeout_deadline_tests {
  use super::*;

  #[test]
  fn channel_open_phase_gets_its_own_budget_after_session_readiness() {
    let started = Instant::now();
    let total_deadline = started + Duration::from_secs(30);
    let session_deadline = phase_deadline(started, Duration::from_secs(10), total_deadline);
    let channel_started = started + Duration::from_secs(12);
    let channel_deadline = phase_deadline(channel_started, Duration::from_secs(10), total_deadline);

    assert_eq!(session_deadline, started + Duration::from_secs(10));
    assert_eq!(channel_deadline, started + Duration::from_secs(22));
  }

  #[test]
  fn total_setup_deadline_caps_each_phase_without_reusing_the_previous_phase_deadline() {
    let started = Instant::now();
    let total_deadline = started + Duration::from_secs(15);
    let session_deadline = phase_deadline(started, Duration::from_secs(10), total_deadline);
    let channel_started = started + Duration::from_secs(12);
    let channel_deadline = phase_deadline(channel_started, Duration::from_secs(10), total_deadline);

    assert_eq!(session_deadline, started + Duration::from_secs(10));
    assert_eq!(channel_deadline, total_deadline);
  }
}

#[cfg(test)]
mod generation_wait_tests {
  use super::*;

  #[tokio::test]
  async fn waits_for_a_replacement_instead_of_returning_the_dead_generation() {
    let current = Arc::new(ArcSwapOption::from(Some(Arc::new(7_u64))));
    let changed = Arc::new(Notify::new());
    let publisher = current.clone();
    let notifier = changed.clone();
    tokio::spawn(async move {
      tokio::task::yield_now().await;
      publisher.store(Some(Arc::new(8)));
      notifier.notify_waiters();
    });

    let generation = wait_for_generation(&current, &changed, Instant::now() + Duration::from_secs(1), |id| {
      *id != 7
    })
    .await
    .expect("replacement session should be published");
    assert_eq!(*generation, 8);
  }

  #[tokio::test]
  async fn does_not_miss_a_notify_waiters_wakeup() {
    // Exercise the publish/notify race repeatedly. The waiter must either observe
    // the new value in its second check or already be registered for the wakeup.
    for value in 1..=100_u64 {
      let current = Arc::new(ArcSwapOption::from(Some(Arc::new(0_u64))));
      let changed = Arc::new(Notify::new());
      let publisher = current.clone();
      let notifier = changed.clone();
      tokio::spawn(async move {
        publisher.store(Some(Arc::new(value)));
        notifier.notify_waiters();
      });

      let generation = tokio::time::timeout(
        Duration::from_secs(1),
        wait_for_generation(&current, &changed, Instant::now() + Duration::from_secs(1), |id| {
          *id != 0
        }),
      )
      .await
      .expect("generation wait must not hang after publication")
      .expect("generation must be published");
      assert_eq!(*generation, value);
    }
  }

  #[tokio::test]
  async fn expired_deadline_wins_over_an_already_published_generation() {
    let current = ArcSwapOption::from(Some(Arc::new(9_u64)));
    let changed = Notify::new();
    let deadline = Instant::now() - Duration::from_millis(1);
    let result = wait_for_generation(&current, &changed, deadline, |_| true).await;
    assert!(
      result.is_none(),
      "a ready Session must not bypass an expired setup deadline"
    );
  }

  #[tokio::test]
  async fn times_out_when_only_the_previous_generation_remains() {
    let current = ArcSwapOption::from(Some(Arc::new(3_u64)));
    let changed = Notify::new();
    let result = wait_for_generation(&current, &changed, Instant::now() + Duration::from_millis(5), |id| {
      *id != 3
    })
    .await;
    assert!(result.is_none());
  }
}
