#pragma once

#include <cstddef>
#include <functional>
#include <initializer_list>
#include <string_view>

#include "asyncnet/event_loop.hpp"
#include "asyncnet/ring_buffer.hpp"

namespace asyncnet {

// Per-fd connection: owns the read/write RingBuffers and the transport side
// of one TCP connection -- reading, writing, backpressure, and teardown.
// Readable and writable are handled independently per the connection model
// (architecture doc §3) -- neither path blocks on or is serialized behind
// the other.
//
// Connection is protocol-agnostic. What happens to the bytes it reads is
// decided by its owner's InputHandler (from M2 on: parse -> inspect ->
// handle), which enqueues responses back through send().
class Connection {
public:
    // Invoked after every successful read with the connection's input
    // buffer. Consumes whatever complete units it can, leaving any partial
    // remainder buffered for the next read, and enqueues responses via
    // send(). It may close the connection (closeAfterFlush(), or implicitly
    // through a send() overflow); the connection re-checks its own state
    // after every call.
    using InputHandler = std::function<void(Connection& connection, RingBuffer& input)>;
    using ClosedHandler = std::function<void(int fd)>;
    // Invoked whenever bytes are actually read from the peer -- the signal
    // an idle-timeout mechanism cares about (architecture doc §5). Not
    // invoked on writes: us successfully flushing data says nothing about
    // whether the peer is still there.
    using ActivityHandler = std::function<void(int fd)>;

    static constexpr std::size_t kDefaultBufferCapacity = 64 * 1024;

    Connection(EventLoop& loop, int fd, InputHandler onInput, ClosedHandler onClosed,
               std::size_t bufferCapacity = kDefaultBufferCapacity,
               ActivityHandler onActivity = nullptr);
    ~Connection();

    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    int fd() const { return fd_; }
    std::size_t bufferCapacity() const { return readBuffer_.capacity(); }

    // Enqueues the concatenation of `parts` for writing, all or nothing:
    // either every byte fits in the write buffer, or nothing is written and
    // the connection is closed -- the close-on-full overflow policy
    // (architecture doc §4). Never a partial response that would corrupt the
    // stream. Taking several parts lets a caller send a frame header and its
    // payload without concatenating them first. Returns false if nothing was
    // enqueued (overflow, or the connection is already closed).
    bool send(std::initializer_list<std::string_view> parts);

    // Stops reading and flushes anything already enqueued before closing --
    // the same orderly teardown as a peer EOF. Used for idle timeouts, and
    // for protocol errors where an explanatory response should still reach
    // the peer before the close.
    //
    // Known limitation: if the peer keeps sending after this point, those
    // bytes sit unread in the kernel at close(), which makes TCP send a
    // reset instead of a clean FIN; a peer that hasn't read the final
    // response yet may lose it. A full "lingering close" (half-close, then
    // drain input for a bounded time) is deferred to M6 hardening.
    void closeAfterFlush();

    // Closes right away, discarding anything still buffered. Public:
    // triggered externally, once a graceful-shutdown grace period has
    // elapsed and this connection is still around -- it already had its
    // chance to flush, so there is no more waiting left to do.
    void closeForShutdown();

private:
    enum class State { Active, Closing, Closed };

    void onEvent(int fd, IOEvent events);
    void onReadable();
    void onWritable();
    void updateInterest();
    // Hysteresis: flips backpressureActive_ on only at the HIGH watermark
    // and off only at LOW, so occupancy hovering near one threshold can't
    // flap EPOLLIN on and off every cycle (architecture doc §4).
    void applyBackpressureWatermarks();

    // Stops reading and, once any buffered response has been flushed,
    // closes the fd. Used for orderly teardown (peer EOF).
    void closeGracefully();
    // Closes the fd right away, discarding anything still buffered. Used
    // for real errors, where continuing to write is pointless.
    void closeImmediately();
    void finalizeClose();

    EventLoop& loop_;
    int fd_;
    RingBuffer readBuffer_;
    RingBuffer writeBuffer_;
    InputHandler onInput_;
    ClosedHandler onClosed_;
    ActivityHandler onActivity_;

    // Above HIGH: stop reading (deregister EPOLLIN) until the write buffer
    // drains back down to LOW. Based purely on write-buffer occupancy --
    // never on how fast (or slowly) the peer happens to be reading.
    std::size_t highWatermark_;
    std::size_t lowWatermark_;

    State state_ = State::Active;
    bool readInterestEnabled_ = true;  // set false once closeGracefully() has run
    bool backpressureActive_ = false;  // toggled purely by write-buffer occupancy
    IOEvent currentInterest_ = IOEvent::None;
};

} // namespace asyncnet
