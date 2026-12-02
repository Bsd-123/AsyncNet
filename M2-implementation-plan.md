# M2 Implementation Plan — Binary Protocol + Message Inspector

Scope only. References the frozen architecture (`async-net-engine-architecture-FINAL.md`); does not modify it. Builds on the finished M1 engine. Goal: a complete, small, fully demoable MVP — the M1 transport now carries a length-prefixed binary protocol, every message flows through `read → parse → inspect → handle → enqueue response → write` (architecture doc §3), and basic metrics are visible live.

Still single-threaded, still level-triggered epoll, still STL containers and ordinary allocation (architecture doc §2, §6, §9). Nothing from M3+ (load generator, multi-worker, optimization).

---

## Wire Format (decided)

Every frame is a fixed 6-byte header followed by the payload. All integers big-endian (network byte order).

```
 0               4       6
 +---------------+-------+---------------------------+
 | payload len   | type  | payload (len bytes)       |
 | u32           | u16   |                           |
 +---------------+-------+---------------------------+
```

- `payload len` counts payload bytes only, not the header. Zero is valid.
- Maximum payload: configurable, default 32 KiB. A header announcing more is a protocol error.
- Message types:

| Type | Name          | Direction       | Payload |
|------|---------------|-----------------|---------|
| 1    | `ECHO`        | both            | arbitrary bytes; the response repeats them unchanged |
| 2    | `PING`        | client → server | arbitrary (may be empty) |
| 3    | `PONG`        | server → client | repeats the `PING` payload so clients can match replies |
| 4    | `STATS`       | client → server | ignored |
| 5    | `STATS_REPLY` | server → client | UTF-8 `key=value` lines: a snapshot of the `MessageInspector` |
| 0xFFFF | `ERROR`     | server → client | UTF-8 human-readable reason |

Any other type received from a client (including server-only types) gets an `ERROR` response and the connection stays open: the frame itself was well-formed. A malformed stream (oversized length) gets an `ERROR` response and the connection is then closed gracefully (flushed, then closed), because the stream can no longer be resynchronized.

---

**1. Protocol Definitions**
Implement: `protocol.hpp` with header constants, `MessageType`, `Message { type, payload }`, big-endian header encode/decode helpers.
Correctness: endianness handled explicitly (never `memcpy` a host-order integer onto the wire); no reliance on struct layout or packing.
Before moving on: unit tests round-trip headers, including boundary lengths (0, max, `UINT32_MAX`) and every byte position.

**2. `FrameParser`**
Implement: streaming parser over the connection's input `RingBuffer`; returns `Complete` (one message extracted and consumed), `NeedMoreData` (nothing consumed), or `PayloadTooLarge`. Stateless between calls — the header is re-peeked from the buffer, so a frame split across any number of reads is handled without extra state.
Correctness: partial header and partial payload never consume bytes; multiple frames in one read are extracted one by one, in order; frames spanning the ring buffer's wrap-around are reassembled correctly; an oversized length is rejected from the header alone, before waiting for a payload that may never fit. The configured maximum frame (header + max payload) must fit in the connection's read buffer, otherwise a legal frame could never complete — enforce this at server construction.
Before moving on: unit tests for partial header, partial payload, multiple frames per buffer, wrap-around, zero-length payload, exactly-max payload, max+1, and byte-at-a-time feeding producing exactly the same messages as one-shot feeding.

**3. Connection Input Seam**
Implement: `Connection` stays protocol-agnostic transport (buffers, backpressure, close). After each successful read it hands its input `RingBuffer` to an `InputHandler` callback supplied by its owner, which consumes what it can and enqueues responses via `Connection::send()`. `send()` is all-or-nothing; a response that doesn't fit in the write buffer is the overflow case and keeps M1's close-on-full policy (architecture doc §4). Add `closeAfterFlush()` for protocol errors (queued responses still go out, then close).
Correctness: the connection must re-check its own state after every handler call — the handler may close it (overflow, protocol error); EOF with a partial frame still buffered discards the fragment and closes gracefully; backpressure (HIGH/LOW) behavior is unchanged from M1.
Before moving on: all M1 `Connection` tests still pass, driven by a test-only raw-echo `InputHandler`; new tests cover handler-requested close-after-flush and overflow via `send()`.

**4. `MessageInspector`**
Implement: per-server counters (architecture doc §8): messages in/out, bytes in/out (whole frames), per-message-type count and bytes, protocol-error count, handling-latency histogram (time from the read that completed a frame to its response being enqueued), optional per-message debug logging. `snapshot()` returns a plain value; `formatSnapshot()` renders it as `key=value` lines for logs and `STATS_REPLY`.
Correctness: owned by the server instance that owns the `EventLoop` — never a global or singleton, no atomics (one thread). Latency histogram is fixed-size (log-linear buckets), so recording never allocates; percentiles are bucket upper bounds and documented as approximations — precise latency measurement is the M3 load generator's job.
Before moving on: unit tests for counting, per-type stats, percentile approximations within one bucket's error, and snapshot formatting.

**5. Application Handler**
Implement: maps a request `Message` to a response `Message` per the table above (`ECHO`, `PING`→`PONG`, `STATS`→`STATS_REPLY`, anything else → `ERROR`).
Correctness: pure request→response logic, no I/O; `STATS_REPLY` reflects counters at the moment the request is handled.
Before moving on: unit tests for every type, including unknown and server-only types.

**6. Server Wiring + Metrics Reporting**
Implement: `EchoServer` becomes `Server` (it's no longer echo-only) configured through a `ServerConfig` (port, idle timeout, shutdown grace period, metrics interval, max payload, per-message logging). The input handler runs the pipeline `parse → inspect → handle → enqueue`. Metrics: a one-line snapshot logged every `metricsInterval` (default 10 s in `main`), and a full summary logged when graceful shutdown completes.
Correctness: the periodic report deadline joins the idle-timeout and shutdown deadlines in the poll-timeout computation, using the same round-up (`ceil`) rule as M1 so it can never busy-spin; an idle server with metrics disabled still blocks indefinitely in `epoll_wait`.
Before moving on: end-to-end tests over real loopback TCP for each message type, oversized-frame close, and the periodic report deadline bounding `runOnce()`.

**7. Demo Client**
Implement: small blocking CLI (`asyncnet_client`) that speaks the protocol — `echo <text>`, `ping`, `stats` — so the MVP can be demoed without hand-crafting binary frames. Reuses `protocol.hpp`. Not a load generator (that's M3).
Before moving on: manual demo against the release server binary works; README documents it.

**8. Testing & Validation**
Implement: the protocol rows of the correctness matrix (architecture doc §13) end-to-end — partial header, partial payload, multiple messages in one read, client disconnect during a message — on top of the existing M1 matrix, plus the 100+ concurrent-clients test upgraded to multiple framed messages per client with per-connection ordering checked.
Before considering M2 done: entire suite passes reliably (no flakiness) under `ASan`+`UBSan`.

---

## M2 Definition of Done

- Builds clean (zero warnings) in `Debug`, `ASan+UBSan`, and `Release`.
- Length-prefixed frames are parsed correctly regardless of how TCP splits or coalesces them: partial header, partial payload, multiple messages in one read, and frames spanning the ring buffer's wrap-around.
- Oversized frames are rejected from the header alone, answered with `ERROR`, and the connection is closed after flushing — without affecting other connections.
- `ECHO`, `PING`/`PONG`, `STATS`/`STATS_REPLY`, and `ERROR` behave as specified end-to-end over real TCP.
- `MessageInspector` counters (messages, bytes, per-type, protocol errors, latency percentiles) are owned by the server instance, never global, and visible through periodic logs, the shutdown summary, and `STATS`.
- All M1 guarantees still hold (backpressure, close-on-full, idle timeout, graceful shutdown, `EAGAIN`/`EINTR` handling).
- 100+ simultaneous clients, each sending multiple framed messages, all receive correct responses in order on a single thread (correctness test, not a performance claim).
- Demo client works against the server; README documents building, running, and the protocol.
- Full test suite passes reliably under sanitizers.
- No multi-threading, custom allocators, lock-free structures, timer wheel, `io_uring`, eBPF/XDP, or extra architectural layers.
