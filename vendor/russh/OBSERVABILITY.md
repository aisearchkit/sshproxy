# Local observability patch

This directory vendors the exact `russh 0.65.4` crate selected by `Cargo.lock`.
The original crates.io package checksum was
`569d8c45e20c123af2fc5ecb4803fde0a98572449ba4c24ed97741d7b02fedf7`.

The source changes include a small channel-read correctness fix and opt-in debug diagnostics for the client Session's
`direct-tcpip` channel-open path and its actual async channel writer:

- Handle sender bounded-queue capacity wait and occupancy;
- time from successful enqueue to Session dispatch, correlated by a caller ID;
- ordinary, priority, and inbound channel-data queue depths;
- the exact `has_any_pending_data` gate, including queued channel count and
  remaining payload bytes, plus duration of each blocked interval;
- entry into SSH peer-window exhaustion and completion of waits of at least 1 ms;
- waits of at least 1 ms for capacity in the bounded inbound channel-data queue.

`channel_open_direct_tcpip_with_diagnostics` carries a caller-provided local
identifier through the Handle queue. It is only used in debug log messages and
is never serialized into SSH packets. The original public
`channel_open_direct_tcpip` API remains available and keeps its behavior.

`ChannelRx` also treats a received `CHANNEL_CLOSE` as terminal EOF, just like
`CHANNEL_EOF`. SSH peers may close a channel without first sending EOF. Previously
that message fell through the reader's ignore branch, which self-woke and remained
pending indefinitely. The reader also has an opt-in sideband signal that records
whether the terminal message was `CHANNEL_EOF` or `CHANNEL_CLOSE`; the ordinary
`AsyncRead` interface and queued-data-before-EOF behavior remain unchanged. sshproxy
uses this signal only for connection diagnostics. Focused regression tests verify both
message kinds and that data queued before `CHANNEL_CLOSE` is still drained first.

The rekey path also bounds packets that arrive after a locally initiated KEXINIT
but before the peer's KEXINIT. That budget now scales with the number of channels
because `window_size` is a per-channel receive window, not a Session-wide budget.
The total is capped at 512 MiB so a peer that stalls rekey cannot grow memory
without bound. Client and server use the same calculation. A regression test covers
zero, 32, and 2048 channels and the hard ceiling; a real-OpenSSH 32-channel soak
exercises repeated rekeys with sustained bidirectional data and TCP backpressure.

These changes affect local read-side interpretation, optional diagnostics, and
rekey-time in-flight packet accounting; they do not alter packet ordering, normal
channel flow control, or Session scheduling.

No queue priority, queue capacity, drain batch size, select branch, flow-control
rule, or window accounting is changed. When upgrading russh, rebase the local
diagnostics and this close-semantics fix onto the new upstream source, then re-run
the real-OpenSSH load/backpressure regression before changing the pinned version.
