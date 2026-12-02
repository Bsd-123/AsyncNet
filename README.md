# AsyncNet

A high-performance async network engine and message inspector, built as a
learning + portfolio project. C++20, Linux, POSIX non-blocking TCP, epoll.

Architecture and milestone roadmap: see
[`async-net-engine-architecture-FINAL.md`](async-net-engine-architecture-FINAL.md)
(frozen baseline). Current milestone plan:
[`M1-implementation-plan_1.md`](M1-implementation-plan_1.md).

**Status:** M1 complete — single-threaded async TCP echo server (non-blocking
TCP on level-triggered epoll, vectored-I/O ring buffers, backpressure,
min-heap idle timeout, graceful `SIGINT`/`SIGTERM` shutdown), verified by a
54-test correctness suite that passes under `Debug`, `ASan+UBSan`, and
`Release`.

## Running

```bash
./build/release/asyncnet_server [port]   # default port 9000
```

Stop with `Ctrl+C` (or `SIGTERM`): the server stops accepting immediately,
flushes in-flight writes for up to 5 seconds, then exits.

## Building

Requires a C++20 compiler, CMake >= 3.20, Ninja, and GoogleTest
(`libgtest-dev` / `libgmock-dev` on Debian/Ubuntu).

```bash
cmake --preset debug          # or: asan-ubsan, release
cmake --build --preset debug
ctest --preset debug
```
