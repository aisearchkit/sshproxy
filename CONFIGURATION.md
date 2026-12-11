# sshproxy configuration reference

Like `ssh -D`, but as an HTTP/SOCKS5 forward proxy, with reconnection built in.

The HTTP listener handles both:
- `CONNECT host:port` — a raw tunnel, used by browsers for HTTPS.
- Plain `http://` requests (`GET http://example.com/ HTTP/1.1`) — forwarded and
  relayed over the same SSH-tunneled connection. Plain `https://` in the request
  line is rejected; clients must use `CONNECT` for that, same as any other proxy.

## Usage

### Pin SSH server host keys

Use `ssh-keyscan` to retrieve a candidate key, then verify its SHA-256 fingerprint
with the SSH server administrator over a trusted channel before using it:

```bash
ssh-keyscan -t ed25519 ssh.example.com 2>/dev/null \
  | awk '$1 !~ /^#/ {print $2 " " $3; exit}' \
  > "$HOME/.ssh/ssh.example.com.pub"
ssh-keygen -lf "$HOME/.ssh/ssh.example.com.pub" -E sha256
```

Fill in a config file:

```yaml
proxy:
  http:
    listen: 127.0.0.1:2080
    #client_header_timeout: 30s  # receive a complete HTTP request header from the client
    #request_send_timeout: 60s  # write HTTP request headers and body to upstream
    #response_header_timeout: 10s  # wait for upstream response headers after request flush
  socks5:
    listen: 127.0.0.1:3080
    #negotiation_timeout: 10s  # SOCKS5 greeting, command parsing and reply
  #session_ready_timeout: 10s  # wait for a usable SSH Session (including recovery)
  #channel_open_timeout: 10s  # wait for one SSH direct-tcpip open operation (queue + reply)
  #tunnel_setup_timeout: 30s  # hard cap on the caller wait for all setup phases
  #buffer_size: 32K  # size suffixes accept K/k, M/m and G/g
  #max_connections: 1024  # default 1024; aggregate copy buffers, SSH receive windows and channel state are budgeted to 512 MiB
  #allow_unauthenticated_remote: true  # all non-loopback proxy/metrics listeners; firewall required

ssh:
  user: <USER>
  # Your private key
  identity_file: <PATH>
  server: <HOST>[:<PORT>]
  # Required: sshproxy refuses unverified host keys.
  server_public_key_file: <PATH>  # required; pin target SSH host key
  # Optional jump host; its host key pin is also required.
  #jump:
  #  user: <USER>                 # defaults to ssh.user
  #  identity_file: <PATH>        # defaults to ssh.identity_file
  #  server: <HOST>[:<PORT>]
  #  server_public_key_file: <PATH>  # required for jump hosts
  # [Re]connection retries (also used to space out reconnects of a session that
  # keeps dying quickly)
  #backoff:
    #min_delay: 1s
    #max_delay: 10s
    #factor: 2.0
  # Send keepalive messages when the connection is idle. This is what detects a
  # silently dead SSH link: the session is dropped and re-established after
  # `threshold` unanswered keepalives. Both values must be positive; interval is
  # capped at 5m and threshold at 10 to avoid excessively slow failure detection.
  #keepalive:
    #interval: 5s
    #threshold: 3
  # Base interval between repeated log lines about the same problem (see "Log
  # messages" below). 0 logs every occurrence.
  #log_repeat_interval: 60s
  # Prefer zlib compression over no compression, when the server supports it.
  # Off by default (matches OpenSSH): most traffic this proxy forwards is
  # already-encrypted TLS or otherwise incompressible, so compressing it just
  # burns CPU. Worth turning on for plain/compressible traffic on a slow or
  # metered link.
  #compression: false
  # Override the preferred symmetric cipher order (OpenSSH names). The first
  # one both sides support wins. Put the fastest cipher for your CPU first --
  # e.g. aes256-gcm@openssh.com if you have AES-NI, chacha20-poly1305@openssh.com
  # if you don't. Defaults to russh's own list (ChaCha20-Poly1305 first) if unset.
  #ciphers: [chacha20-poly1305@openssh.com, aes256-gcm@openssh.com]
  # Override the preferred key-exchange algorithm order. Only affects how long
  # the handshake takes on (re)connect, not ongoing throughput.
  #kex: [curve25519-sha256]
  # Per-channel SSH flow-control receive window. Defaults to 128K; the memory budget accounts for this per tunnel. Raising it can help
  # throughput on high-latency links carrying large transfers.
  #window_size: 128K  # lowercase k/m/g suffixes are also accepted
  # Largest single SSH packet russh will emit. Defaults to 32K (the SSH
  # protocol's mandated minimum). Raising it trades a little latency for less
  # per-packet framing/MAC overhead on bulk transfers.
  #max_packet_size: 32K  # valid range: 32K..65535; k/m/g suffixes are case-insensitive
```

HTTP timeout settings are scoped under `proxy.http` because they govern distinct stages
of the client-to-proxy and proxy-to-upstream request path:

- `client_header_timeout` bounds receiving the complete HTTP request headers from the
  client (default 30 seconds).
- `request_send_timeout` bounds sending the complete HTTP request (headers and body)
  from the proxy to the upstream transport (default 60 seconds). The timer completes only
  after Hyper has consumed the request body (or observed it is empty) and the upstream
  writer flush succeeds;
  uploads are not buffered in memory. Hyper's HTTP/1 client handshake is local setup,
  not a network exchange, so there is no separate upstream-handshake timeout.
- `response_header_timeout` starts after that point and bounds waiting for upstream
  response headers (default 10 seconds). It does not limit streaming the response body.

`proxy.socks5.negotiation_timeout` independently bounds SOCKS5 greeting, command parsing,
and success/failure reply operations (default 10 seconds).

SSH tunnel establishment has three distinct bounds, shared by HTTP and SOCKS5:

- `proxy.session_ready_timeout` bounds each wait for an active SSH Session, including
  waiting for a replacement after a Session is lost (default 10 seconds).
- `proxy.channel_open_timeout` bounds the caller's wait for one SSH `direct-tcpip`
  channel-open operation after a live Session is selected (default 10 seconds). It
  includes local russh queue admission and the server response, but not Session readiness.
- `proxy.tunnel_setup_timeout` is the hard wall-clock ceiling for how long the client
  request waits for complete tunnel establishment, including readiness waits, channel
  opens and recovery retries (default 30 seconds).

These are independent stage limits under one total cap; no phase silently reuses another
phase's timeout. Once an SSH channel-open request has been submitted, SSH has no remote
cancellation message: its background task remains tracked until the server replies or the
Session dies. A late successful channel is immediately closed, and the pending-open slot is
retained meanwhile so retries cannot pile up on a destination that is still stuck. The
number of outstanding open tasks is bounded by the pending-open capacity.

For example, allow a 60-second upload while giving the upstream application 30 seconds to
begin responding:

```yaml
proxy:
  http:
    listen: 127.0.0.1:2080
    request_send_timeout: 60s
    response_header_timeout: 30s
  session_ready_timeout: 10s
  channel_open_timeout: 10s
  tunnel_setup_timeout: 30s
```

A response-header timeout can occur after the request has already been sent upstream;
for non-idempotent requests, the outcome may therefore be unknown and the proxy does not
retry the request automatically.

## Terminal UI

When stderr is a terminal, sshproxy clears the screen, hides the cursor and keeps a
four-line status bar at the bottom while the log scrolls above it:

```
 ERROR 27s +2 │ Failed to connect to SSH server ssh.example.com:22: Connection refused …
 ● ONLINE │ user@ssh.example.com:22 via user@gateway.example.com:22 │ session #3 up 1h02m │ reconnects 2
 ▲   1.50 KB/s ▁▁▃▇█▅▂▁▁▁▁▁  ▼   3.00 MB/s ▁▂▅█▇▅▃▂▁▁▁▁ │ total ▲ 12.00 MB ▼ 3.00 GB │ uptime 2h02m │ mem 20.00 MB
 HTTP 127.0.0.1:8080  2 active · 120 total · 0 failed │  SOCKS5 127.0.0.1:1080  5 active · 20 total · 1 failed
```

- **Line 1** shows the latest warning or error from the log, with a countdown, for 30
  seconds (`+N` = more alerts still active); afterwards it shows the name and slogan again.
- **Line 2** is the SSH session: `ONLINE`, `CONNECTING` (first connection) or `OFFLINE`
  (retrying), the target, session number and uptime, reconnect count, failed attempts,
  and destinations currently blocked locally.
- **Line 3** is tunnel throughput (current rate with a short history graph, and totals),
  process uptime and memory.
- **Line 4** is each listener with its active / total / failed connections.

Ctrl+C restores the terminal and exits with status 130. SIGTERM performs the same coordinated
shutdown and exits with status 0 so systemd treats an intentional stop as successful. The bar is not
drawn on terminals smaller than 40x8. Use `--no-ui` for plain log output; it is also
off automatically when stderr is not a terminal (pipes, files, services) and with
`--log-format systemd`. Add `--log-file ./logs/sshproxy.log` to persist logs while
keeping the normal stderr/journald output. The directory is created automatically and
files rotate daily in UTC (for example, `sshproxy.2026-12-01.log`). File writes run on a
background worker. The totals are also exported on `/metrics` as
`sshproxy_tunnel_sent_bytes_total` and `sshproxy_tunnel_received_bytes_total`.

## Jump host

`ssh.jump` makes sshproxy do what `ssh -J jump target -D ...` does, with the same
reconnection behaviour as without a jump: it opens an SSH session to the jump host,
asks it for a `direct-tcpip` channel to `ssh.server`, and runs the real SSH session
inside that channel. Everything proxied goes through the real session, so the jump host
only ever sees one opaque SSH stream.

```yaml
ssh:
  user: myuser
  identity_file: $HOME/.ssh/id_ed25519
  server: target.example.com:22     # resolved and dialled from the jump host
  server_public_key_file: ~/.ssh/target.example.com.pub
  jump:
    server: gateway.example.net:22
    server_public_key_file: ~/.ssh/gateway.example.net.pub
```

Authentication and host-key pinning are independent per hop. The two sessions live and
die together: if either one fails (keepalive timeout, I/O error, ...), both are
re-established, and the log says which hop it was. The keepalive settings apply to both
hops. The jump host needs `AllowTcpForwarding` enabled (the OpenSSH default).

## Reconnection behaviour

The SSH session is re-established **only when the SSH session itself fails**:
keepalive timeout, I/O error, the server disconnecting, or a protocol error. Whether
the *destinations* you proxy to are reachable plays no part in that decision.

In particular, a destination that refuses the connection or never answers (a host
that is down, filtered, or unreachable from the SSH server -- or the whole network
behind the SSH server being down) only fails *that one request*, with a `502` (refused) /
`504` (no answer) for HTTP, or a SOCKS5 error reply. The SSH session, and every other connection
sharing it, is left alone: reconnecting wouldn't help, since the same server would
fail the same way on the new session.

The one exception is a known russh limitation: if the server's rejection reason for
a forwarding request isn't valid UTF-8, russh itself tears the session down. sshproxy
then reconnects (the session really is gone) and refuses that destination locally
for a while (escalating 30s .. 1h) so it can't keep doing it.

## Connection lifecycle flow

```mermaid
flowchart TD
    A[Client asks for tunnel to host:port] --> B{Destination currently poisoned?}
    B -- Yes --> B1[Reject locally with Blocked<br/>remaining cooldown]
    B -- No --> C{Is there a live SSH session?}
    C -- No --> C1[Wait within session_ready_timeout]
    C1 --> C2[Reconnect with backoff if SSH session itself died]
    C2 --> D[Acquire pending-open slot for this destination]
    C -- Yes --> D
    D --> E[Open direct-tcpip channel<br/>within channel_open_timeout]

    E --> F{SSH server replied before the stage or total deadline?}
    F -- Refused --> F1[Rejected<br/>SSH server refused forwarding]
    F -- No answer before timeout --> F2[OpenTimeout or SetupTimeout<br/>stage or total deadline expired]
    F -- Channel opened --> G[Return ChannelConn to proxy]

    E --> H{SSH session died mid-open or keepalive/IO/protocol error?}
    H -- Yes --> H1[connector_loop detects session loss]
    H1 --> H2[Reconnect with exponential backoff]
    H2 --> H3[Retry within session_ready_timeout and total tunnel_setup_timeout]
    H3 --> I{Did the replacement session live?}
    I -- Yes --> E
    I -- No --> I1[NoSession / SessionLost / SetupTimeout]

    F1 --> J[Per-destination failure only
    not a session failure]
    F2 --> J
    J --> K[Log and continue; other tunnels unchanged]

    H --> L{Was this the russh parse-bug case?<br/>server rejection reason not valid UTF-8}
    L -- Yes --> M[Poison destination with escalating cooldown]
    M --> N[Reject future attempts locally for a while]
    N --> O[Later probe still allowed at intervals<br/>so recovery can be detected early]

    H1 -. session health issue .-> H2
```

This is the main behavioral boundary in the codebase: a healthy SSH session is
reused across many destination failures, while a broken SSH session triggers
reconnects and re-authentication. Destination-only failures never cause the whole
session to be torn down unless the SSH layer itself is what failed.

## Log messages

- `Established SSH session #N with ...` / `SSH connection lost after <time>: <reason>`
  -- the SSH session's own lifecycle, with the real reason (e.g. `keepalive timeout`).
- `#<n> <socks5|http> <host:port>: <reason>` (warn) -- one proxied connection failed.
  The reason says whether the SSH session is down (`no SSH session available ...`),
  the server answered but refused (`SSH server refused: ...`), or got no answer
  (`no answer to SSH channel-open ... SSH session is up`). Session readiness and total
  tunnel setup deadlines have separate error/metric outcomes. Failures are tracked *per
  destination*: the first two are logged immediately, then the gap between lines
  starts at `log_repeat_interval` and doubles up to 16x, and each line carries the
  running count (`[failure #28, failing for 2m14s]`). A global cap per interval bounds
  the output when many destinations fail at once.
- `... not attempted: an earlier request to it got no answer and is still pending on
  the SSH server` -- after one request to a destination times out, further requests for
  *that destination* are failed locally (one probe at a time) until the server answers
  the earlier one. This protects the SSH session: sshd resolves and connects
  destinations synchronously, so a stream of requests for a dead name can stall it
  until keepalives time out. Other destinations are unaffected.
- `... closed after <time> with no reply (client sent N bytes)` (warn) -- the tunnel
  opened but the destination closed it without sending anything (an HTTPS client sees
  "unexpected EOF"). Rate-limited per destination like failures (`[occurrence #N ...]`).
- `... the SSH session was invalidated while this tunnel was active` (warn) -- the
  established tunnel ended because its underlying SSH session was lost; the log says
  this explicitly instead of grouping it with an ordinary peer disconnect. The SSH
  reconnect loop establishes a replacement session.
- `... TCP peer or an intermediate network device reset the connection` (warn) -- an
  established tunnel was reset, but because CONNECT carries encrypted bytes the proxy
  cannot prove whether the destination, a load balancer, firewall, or another network
  hop sent the reset. The original I/O error and elapsed time are included.
- `<host:port>: reachable again after N failed attempts over <time>` (info) -- a
  destination that had been failing for a while works again.

Build

```
# cargo build --release
```

and run

```
# sshproxy -c my.conf
```

Log lines are timestamped in the local time zone (`2026-10-18T20:52:01+08:00`); set
`TZ` to override. When running from systemd, consider using `--log-format=systemd`
(no timestamp; journald adds its own).

## CI Release

```bash
git tag v0.1.0
git push origin v0.1.0
```
