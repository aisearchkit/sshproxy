use super::*;

/// Human-readable reason an established session ended.
fn describe_disconnect(reason: &client::DisconnectReason<russh::Error>, config: &Config) -> String {
  match reason {
    client::DisconnectReason::ReceivedDisconnect(d) => {
      format!("server sent disconnect [{:?}] {}", d.reason_code, d.message)
    }
    client::DisconnectReason::Error(russh::Error::KeepaliveTimeout) => format!(
      "keepalive timeout, server silent for ~{}",
      human_duration(config.keepalive_interval * (u32::from(config.keepalive_threshold) + 1))
    ),
    client::DisconnectReason::Error(russh::Error::HUP) => "connection closed by the server".to_owned(),
    client::DisconnectReason::Error(russh::Error::IO(e)) => format!("I/O error: {e}"),
    client::DisconnectReason::Error(e) => e.to_string(),
  }
}

/// Builds the russh client configuration shared by all reconnect attempts.
fn make_client_config(config: &Config, window_size: u32) -> Arc<client::Config> {
  Arc::new(client::Config {
    keepalive_interval: if config.keepalive_interval.is_zero() {
      None
    } else {
      Some(config.keepalive_interval)
    },
    keepalive_max: config.keepalive_threshold.into(),
    preferred: config.preferred.clone(),
    window_size,
    maximum_packet_size: config.max_packet_size,
    ..Default::default()
  })
}

/// Waits for either hop to die. With ProxyJump, the target session depends on the
/// jump session's channel, so either disconnect invalidates the established path.
async fn wait_for_disconnect<'a>(
  disconnected: &'a Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
  jump: Option<&'a JumpSession>,
) -> (&'a client::DisconnectReason<russh::Error>, bool) {
  match jump {
    None => (disconnected.wait().await, false),
    Some(jump) => tokio::select! {
      reason = disconnected.wait() => (reason, false),
      reason = jump.disconnected.wait() => (reason, true),
    },
  }
}

/// Removes the dead generation before notifying its subscribers, preserving the
/// distinction used by pending channel opens to poison only the known russh bug.
fn invalidate_generation(
  current: &Arc<ArcSwapOption<HandleGeneration>>,
  generation: &HandleGeneration,
  channel_reject_parse_bug: bool,
) {
  current.store(None);
  let state = if channel_reject_parse_bug {
    SessionState::ChannelRejectParseBug
  } else {
    SessionState::Dead
  };
  let _ = generation.invalidated_tx.send(state);
}

/// Handles the known malformed CHANNEL_OPEN_FAILURE reason separately from genuine
/// transport instability. The caller reconnects immediately after the fixed delay.
async fn handle_channel_reject_parse_bug(session_nr: u64, throttle: &mut LogThrottle) {
  match throttle.record() {
    Some((count, elapsed)) => {
      let suffix = if count > 1 {
        format!(" ({count} times over {})", human_duration(elapsed))
      } else {
        String::new()
      };
      log::warn!(
        "SSH session #{session_nr} was torn down by russh because a forwarding request's rejection reason \
         from the SSH server wasn't valid UTF-8; reconnecting{suffix}. This is not link instability."
      );
    }
    None => log::debug!(
      "Forwarding-request-rejection parse failure again (#{}), reconnecting",
      throttle.count()
    ),
  }
  tokio::time::sleep(CHANNEL_REJECT_BUG_RECONNECT_DELAY).await;
}

/// Logs and applies the recovery policy for an ordinary established-session loss.
/// A healthy-lived session resets the instability curve; a quick death backs off.
async fn recover_after_disconnect(
  lived: Duration,
  reason_text: String,
  quick_death_throttle: &mut LogThrottle,
  unstable_link_delay: Duration,
  config: &Config,
) -> Duration {
  if lived >= MIN_HEALTHY_LIFETIME {
    log::error!("{reason_text}; reconnecting");
    quick_death_throttle.reset();
    return config.backoff_min_delay;
  }

  match quick_death_throttle.record() {
    Some((count, elapsed)) => {
      let suffix = if count > 1 {
        format!(" ({count} quick disconnects over {})", human_duration(elapsed))
      } else {
        String::new()
      };
      log::error!(
        "{reason_text}{suffix}; link looks unstable, reconnecting in {}",
        human_duration(unstable_link_delay)
      );
    }
    None => log::debug!(
      "{reason_text} (quick disconnect #{}); reconnecting in {}",
      quick_death_throttle.count(),
      human_duration(unstable_link_delay)
    ),
  }
  tokio::time::sleep(unstable_link_delay).await;
  unstable_link_delay
    .mul_f32(config.backoff_factor)
    .min(config.backoff_max_delay)
}

/// Owns the one live SSH session: connect (with backoff), publish it, wait until it
/// dies *for its own reasons*, repeat. See the module docs for why nothing about the
/// destinations being proxied is ever consulted here.
pub(in crate::ssh_connector) async fn connector_loop(
  config: Config,
  current: Arc<ArcSwapOption<HandleGeneration>>,
  changed: Arc<Notify>,
  mut shutdown: watch::Receiver<bool>,
) {
  let backoff = ExponentialBuilder::new()
    .without_max_times()
    .with_min_delay(config.backoff_min_delay)
    .with_max_delay(config.backoff_max_delay)
    .with_factor(config.backoff_factor);
  let window_size = config.window_size;
  let ssh_config = make_client_config(&config, window_size);
  // Same settings for the jump-host session, but a wider per-channel window (see
  // `BackoffContext::jump_ssh_config`).
  let jump_ssh_config = make_client_config(&config, window_size.saturating_mul(4).max(8 * 1024 * 1024));
  let config = Arc::new(config);

  // A session that dies almost immediately after connecting (keepalive timeout,
  // protocol error, server dropping us, ...) means the network is still bad, not that
  // this particular reconnect attempt was unlucky. Without this, an unstable link
  // turns into a tight reconnect loop -- hammering the SSH server and flooding the log
  // every few seconds without ever actually recovering. `backon` already backs off
  // *failed connection attempts* (via `failure_throttle`); this backs off, and
  // throttles the logging for, *connections that succeeded but didn't last*, using
  // the same configured curve.
  let mut unstable_link_delay = config.backoff_min_delay;
  let mut quick_death_throttle = LogThrottle::new(config.log_repeat_interval);
  let mut channel_reject_bug_throttle = LogThrottle::new(config.log_repeat_interval);
  let mut session_nr: u64 = 0;

  loop {
    if *shutdown.borrow() {
      return;
    }
    let mut ctx = BackoffContext {
      config: config.clone(),
      ssh_config: ssh_config.clone(),
      jump_ssh_config: jump_ssh_config.clone(),
      disconnected: Arc::new(SetOnce::<client::DisconnectReason<russh::Error>>::new()),
      failure_throttle: LogThrottle::new(config.log_repeat_interval),
    };
    let result = {
      let retry = connect_attempt.retry(backoff).context(&mut ctx);
      tokio::pin!(retry);
      tokio::select! {
        biased;
        signal_result = shutdown.changed() => {
          if signal_result.is_err() || *shutdown.borrow() {
            log::info!("SSH connector stopped during connection/reconnection attempt");
            return;
          }
          continue;
        }
        (_, result) = &mut retry => result,
      }
    };
    let disconnected = ctx.disconnected.clone();
    let prior_connect_failures = ctx.failure_throttle.count();
    let prior_connect_failures_elapsed = ctx.failure_throttle.first_at().map(|t| t.elapsed());
    let Established { handle, remote, jump } = match result {
      Ok(established) => established,
      Err(_) => unreachable!("Backoff should be perpetual"),
    };

    session_nr += 1;
    let (invalidated_tx, _) = watch::channel(SessionState::Alive);
    let generation = Arc::new(HandleGeneration {
      id: session_nr,
      handle,
      invalidated_tx,
    });
    current.store(Some(generation.clone()));
    changed.notify_waiters();

    // Whether *this* session will turn out to be another quick death isn't known yet,
    // but whether we're already in the middle of a string of them is -- use that as
    // the level for "we're back" too, so one connect/disconnect cycle during a storm
    // logs as a consistently quiet (or consistently visible) unit. Two independent
    // things can put us "in a storm": generic transport failures
    // (`quick_death_throttle`) and the known channel-reject-parse-bug
    // (`channel_reject_bug_throttle`), which bypasses `quick_death_throttle` entirely
    // -- so both have to be checked here.
    let in_storm =
      quick_death_throttle.count() >= ALWAYS_LOG_FIRST_N || channel_reject_bug_throttle.count() >= ALWAYS_LOG_FIRST_N;
    let after = match prior_connect_failures_elapsed {
      Some(elapsed) if prior_connect_failures > 0 => format!(
        " (after {prior_connect_failures} failed attempt{} over {})",
        if prior_connect_failures == 1 { "" } else { "s" },
        human_duration(elapsed)
      ),
      _ => String::new(),
    };
    let established_msg = format!("Established SSH session #{session_nr} with {remote}{after}; forwarding connections");
    if in_storm {
      log::debug!("{established_msg}");
    } else {
      log::info!("{established_msg}");
    }
    config.metrics.record_ssh_established();

    // Nothing but the session's own health ends this wait: the handler's
    // `disconnected` callback fires on keepalive timeout, I/O error, server
    // disconnect or protocol error. Proxy-side connect failures never reach it.
    //
    // With a jump host there are two sessions, and either one dying makes the other
    // useless (the real session runs inside a channel of the jump session; the jump
    // session exists only to carry it), so wait for whichever goes first.
    let established_at = Instant::now();
    let disconnect_result = tokio::select! {
      biased;
      signal_result = shutdown.changed() => {
        if signal_result.is_err() || *shutdown.borrow() {
          log::info!("Stopping SSH session #{session_nr} after proxy tunnels drained");
          if let Err(error) = generation.handle.disconnect(
            russh::Disconnect::ByApplication,
            "sshproxy shutting down",
            "",
          ).await {
            log::warn!("Could not send SSH disconnect for session #{session_nr}: {error}");
          }
          if let Some(jump) = jump.as_ref()
            && let Err(error) = jump._handle.disconnect(
              russh::Disconnect::ByApplication,
              "sshproxy shutting down",
              "",
            ).await
          {
            log::debug!("Could not send Jump Host disconnect for SSH session #{session_nr}: {error}");
          }
          // The handler callback is the authoritative indication that russh's
          // session task has processed the disconnect. Bound it independently; the
          // process-wide 30-second deadline remains the final hard stop.
          match timeout(Duration::from_secs(3), disconnected.wait()).await {
            Ok(_) => log::info!("SSH session #{session_nr} disconnect callback completed"),
            Err(_) => log::warn!("SSH session #{session_nr} did not complete its disconnect callback within 3s"),
          }
          if let Some(jump) = jump.as_ref() {
            match timeout(Duration::from_secs(1), jump.disconnected.wait()).await {
              Ok(_) => log::info!("Jump Host disconnect callback for SSH session #{session_nr} completed"),
              Err(_) => log::debug!("Jump Host session for SSH session #{session_nr} did not complete its disconnect callback"),
            }
          }
          // Intentional shutdown is still a completed session loss for resource
          // accounting and readiness. Keep this in sync with the unexpected-loss path.
          config.metrics.record_ssh_lost();
          current.store(None);
          let _ = generation.invalidated_tx.send(SessionState::Stopping);
          changed.notify_waiters();
          return;
        }
        continue;
      }
      result = wait_for_disconnect(&disconnected, jump.as_ref()) => result,
    };
    let (disconnect_reason, jump_died_first) = disconnect_result;
    let lived = established_at.elapsed();
    config.metrics.record_ssh_lost();
    let is_channel_reject_bug = matches!(
      disconnect_reason,
      client::DisconnectReason::Error(russh::Error::SshEncoding(_))
    );
    // Take the dead generation out of circulation, then let every ChannelConn (and
    // `Connector::connect`'s poisoning check) that subscribed to it find out on its
    // own, with the specific reason attached; no need to wait for them here.
    invalidate_generation(&current, &generation, is_channel_reject_bug);

    // russh tears down the *entire session* when it can't parse a field inside a
    // per-channel message -- observed concretely for CHANNEL_OPEN_FAILURE, whose
    // "reason" text some servers (Win32-OpenSSH included) don't always send as valid
    // UTF-8. That's a business-level failure (this one forwarding request got
    // rejected) getting surfaced as a transport-level one (the whole session is dead)
    // -- a russh-internal coupling we can't undo from here.
    //
    // What we *can* fix on our side: not treating it like a real network problem. These
    // disconnects get their own throttle and a small fixed reconnect delay, and never
    // touch `quick_death_throttle` / `unstable_link_delay` -- so one destination that
    // needs a VPN nobody turned on can't be mistaken for the link being flaky.
    // `Connector::connect` additionally poisons the destination it was opening, so it
    // stops being able to take down session after session.
    if *shutdown.borrow() {
      return;
    }
    if is_channel_reject_bug {
      handle_channel_reject_parse_bug(session_nr, &mut channel_reject_bug_throttle).await;
      continue;
    }

    let mut reason_text = if jump_died_first {
      format!(
        "SSH connection lost after {}: the jump host session ended: {}",
        human_duration(lived),
        describe_disconnect(disconnect_reason, &config)
      )
    } else {
      format!(
        "SSH connection lost after {}: {}",
        human_duration(lived),
        describe_disconnect(disconnect_reason, &config)
      )
    };
    // The real session runs inside a channel of the jump session, so when the jump
    // session goes at about the same time, all the real one saw was its transport
    // closing underneath it. Say what actually happened.
    if !jump_died_first && let Some(jump_reason) = jump.as_ref().and_then(|jump| jump.disconnected.get()) {
      reason_text.push_str(&format!(
        " (the jump host session had ended: {})",
        describe_disconnect(jump_reason, &config)
      ));
    }

    unstable_link_delay = recover_after_disconnect(
      lived,
      reason_text,
      &mut quick_death_throttle,
      unstable_link_delay,
      &config,
    )
    .await;
  }
}
