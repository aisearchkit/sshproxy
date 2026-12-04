use super::*;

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
