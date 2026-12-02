# AsyncNet

A high-performance async network engine and message inspector, built as a
learning + portfolio project. C++20, Linux, POSIX non-blocking TCP, epoll.

Architecture and milestone roadmap: see
[`async-net-engine-architecture-FINAL.md`](async-net-engine-architecture-FINAL.md)
(frozen baseline). Milestone plans:
[`M1-implementation-plan_1.md`](M1-implementation-plan_1.md),
[`M2-implementation-plan.md`](M2-implementation-plan.md).

**Status:** M2 — the MVP. A single-threaded async TCP server speaking a
length-prefixed binary protocol, with a `MessageInspector` reporting live
metrics. Built on the M1 engine: non-blocking TCP on level-triggered epoll,
vectored-I/O ring buffers, backpressure with close-on-full overflow, min-heap
idle timeout, and graceful `SIGINT`/`SIGTERM` shutdown. Verified by a
correctness suite that passes under `Debug`, `ASan+UBSan`, and `Release`.

## Building

Requires a C++20 compiler, CMake >= 3.20, Ninja, and GoogleTest
(`libgtest-dev` / `libgmock-dev` on Debian/Ubuntu).

```bash
cmake --preset release        # or: debug, asan-ubsan
cmake --build --preset release
ctest --preset release
```

## Running

```bash
./build/release/asyncnet_server [port] [--log-messages]   # default port 9000
```

- Logs a one-line metrics snapshot every 10 seconds.
- Closes connections that send nothing for 60 seconds.
- `--log-messages` logs one line per message in each direction.
- Stop with `Ctrl+C` (or `SIGTERM`): the server stops accepting immediately,
  flushes in-flight responses for up to 5 seconds, logs a full metrics
  summary, then exits.

Talk to it with the demo client:

```console
$ ./build/release/asyncnet_client echo "hello, AsyncNet"
hello, AsyncNet
$ ./build/release/asyncnet_client ping seq-1
PONG seq-1 rtt=214us
$ ./build/release/asyncnet_client stats
messages_in=3
bytes_in=38
...
latency_p99_ns=48636
```

`--host` and `--port` select the server (default `127.0.0.1:9000`).

## Protocol

Every frame is a 6-byte header followed by the payload. All integers are
big-endian.

```
[u32 payload length][u16 type][payload ...]
```

The length counts payload bytes only. The maximum payload is 32 KiB by default.

| Type     | Name          | Direction       | Payload |
|----------|---------------|-----------------|---------|
| `1`      | `ECHO`        | both            | arbitrary bytes, returned unchanged |
| `2`      | `PING`        | client → server | arbitrary (may be empty) |
| `3`      | `PONG`        | server → client | the `PING` payload |
| `4`      | `STATS`       | client → server | ignored |
| `5`      | `STATS_REPLY` | server → client | `key=value` lines: the server's metrics |
| `0xFFFF` | `ERROR`       | server → client | human-readable reason |

- A well-formed frame of any other type gets an `ERROR` reply, and the
  connection stays open.
- A header announcing more than the maximum payload is a protocol error. The
  server sends `ERROR`, flushes it, and closes the connection, because the
  stream can't be resynchronized.
- Frames may be split or coalesced arbitrarily by TCP. Responses always come
  back in request order.

## Metrics

The `MessageInspector` counts messages and bytes in each direction, per
message type, plus protocol errors. It also tracks server-side handling
latency: the time from the read that completed a frame to its response being
enqueued, reported as min, mean, p50, p95, p99, and max. Percentiles come
from a fixed-size log-linear histogram and are accurate to within 12.5%.
Precise end-to-end latency measurement is the M3 load generator's job.
