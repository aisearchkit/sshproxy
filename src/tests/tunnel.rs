//! Tunnel tests grouped by copy semantics, half-close, real TCP lifecycle and benchmarks.

use super::*;

#[path = "tunnel/benchmark.rs"]
mod benchmark;
#[path = "tunnel/copy.rs"]
mod copy;
#[path = "tunnel/half_close.rs"]
mod half_close;
#[path = "tunnel/tcp_lifecycle.rs"]
mod tcp_lifecycle;
