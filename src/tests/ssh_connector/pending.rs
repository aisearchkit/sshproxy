use super::*;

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

mod pending_open_tests {
  use super::*;
  use crate::inet_addr::HostAddr;
  use crate::ssh_connector::pending::PendingOpenWaitGuard;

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

  #[tokio::test]
  async fn a_new_request_waits_for_an_unanswered_open_instead_of_failing_immediately() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("wait-for-answer.example");
    let first = pending.acquire(1, &dst).unwrap();
    pending.mark_timed_out(1, first.attempt_id, &dst);

    let waiting = {
      let pending = pending.clone();
      let dst = dst.clone();
      tokio::spawn(async move {
        pending
          .wait_until_unblocked(1, &dst, Instant::now() + Duration::from_secs(1))
          .await
      })
    };
    tokio::task::yield_now().await;

    pending.mark_answered(1, first.attempt_id, &dst);
    assert!(
      waiting.await.unwrap(),
      "a late server answer should release waiting callers"
    );
    let next = pending
      .acquire(1, &dst)
      .expect("the next caller can now submit its own open");
    drop((first, next));
  }

  #[tokio::test]
  async fn waiting_request_is_released_when_the_old_session_drops_the_pending_slot() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("wait-for-session-drop.example");
    let first = pending.acquire(1, &dst).unwrap();
    pending.mark_timed_out(1, first.attempt_id, &dst);

    let waiting = {
      let pending = pending.clone();
      let dst = dst.clone();
      tokio::spawn(async move {
        pending
          .wait_until_unblocked(1, &dst, Instant::now() + Duration::from_secs(1))
          .await
      })
    };
    tokio::task::yield_now().await;

    drop(first);
    assert!(
      waiting.await.unwrap(),
      "session teardown must release the destination wait"
    );
    let next = pending.acquire(1, &dst).expect("a replacement open can be admitted");
    drop(next);
  }

  #[tokio::test]
  async fn waiting_request_respects_its_deadline() {
    let pending = Arc::new(PendingOpens::default());
    let dst = dst("wait-deadline.example");
    let first = pending.acquire(1, &dst).unwrap();
    pending.mark_timed_out(1, first.attempt_id, &dst);

    assert!(
      !pending
        .wait_until_unblocked(1, &dst, Instant::now() + Duration::from_millis(10))
        .await,
      "a permanently unanswered open must not hold a request beyond its deadline"
    );
    drop(first);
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
