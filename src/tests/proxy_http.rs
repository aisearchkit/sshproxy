use super::*;

mod header_tests {
  use super::*;

  #[test]
  fn maps_each_connector_failure_to_the_expected_http_status() {
    let cases = [
      (ConnectError::ShuttingDown, 503),
      (ConnectError::OpenTimeout { waited: Duration::ZERO }, 504),
      (ConnectError::SetupTimeout { waited: Duration::ZERO }, 504),
      (ConnectError::Suspended, 504),
      (ConnectError::NoSession { waited: Duration::ZERO }, 503),
      (ConnectError::SessionLost { detail: "lost".into() }, 503),
      (ConnectError::ChannelOpenTaskFailed { detail: "panic".into() }, 502),
      (ConnectError::CapacityExceeded { max_pending: 1 }, 503),
      (
        ConnectError::Rejected {
          reason: "refused".into(),
        },
        502,
      ),
      (
        ConnectError::Blocked {
          remaining: Duration::from_secs(1),
        },
        502,
      ),
    ];
    for (error, expected) in cases {
      assert_eq!(status_for(&error), expected, "{error:?}");
    }
  }

  #[test]
  fn strips_connection_nominated_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(CONNECTION, "keep-alive, X-Internal-Route".parse().unwrap());
    headers.insert("x-internal-route", "private".parse().unwrap());
    headers.insert("x-end-to-end", "keep".parse().unwrap());
    strip_hop_by_hop_headers(&mut headers);
    assert!(!headers.contains_key(CONNECTION));
    assert!(!headers.contains_key("x-internal-route"));
    assert_eq!(headers.get("x-end-to-end").unwrap(), "keep");
  }
}

#[path = "proxy_http/connect.rs"]
mod connect;
#[path = "proxy_http/e2e.rs"]
mod e2e;
#[path = "proxy_http/forward_streaming.rs"]
mod forward_streaming;
#[path = "proxy_http/lifecycle.rs"]
mod lifecycle;
#[path = "proxy_http/request_send.rs"]
mod request_send;
#[path = "proxy_http/response_lifecycle.rs"]
mod response_lifecycle;
#[path = "proxy_http/support.rs"]
mod support;
