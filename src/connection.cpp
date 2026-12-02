#include "asyncnet/connection.hpp"

#include <unistd.h>

#include <cstddef>
#include <cstring>
#include <string>

#include "asyncnet/logger.hpp"

namespace asyncnet {

Connection::Connection(EventLoop& loop, int fd, InputHandler onInput, ClosedHandler onClosed,
                        std::size_t bufferCapacity, ActivityHandler onActivity)
    : loop_(loop),
      fd_(fd),
      readBuffer_(bufferCapacity),
      writeBuffer_(bufferCapacity),
      onInput_(std::move(onInput)),
      onClosed_(std::move(onClosed)),
      onActivity_(std::move(onActivity)),
      highWatermark_(bufferCapacity * 3 / 4),
      lowWatermark_(bufferCapacity / 4) {
    loop_.reactor().registerFd(fd_, IOEvent::Readable,
                                [this](int f, IOEvent e) { onEvent(f, e); });
    currentInterest_ = IOEvent::Readable;
}

Connection::~Connection() {
    // Normal teardown always goes through finalizeClose(), which already
    // closed the fd (deferred) and set state_ = Closed. This is a safety
    // net for abrupt teardown paths (e.g. an owner clearing its connection
    // map directly, without draining each one gracefully first) -- fd
    // closed exactly once, ownership never ambiguous either way.
    if (state_ != State::Closed) {
        loop_.reactor().removeFd(fd_);
        close(fd_);
    }
}

void Connection::onEvent(int fd, IOEvent events) {
    if (hasEvent(events, IOEvent::Error)) {
        ASYNCNET_LOG_WARN("connection fd=" + std::to_string(fd) +
                           ": socket error, closing");
        closeImmediately();
        return;
    }

    // Both directions are independent: handling one never blocks on or
    // depends on the other's outcome, even though both can be ready in the
    // same dispatch. HangUp also routes through onReadable() so a final
    // in-flight readv() gets a chance to observe the 0-byte EOF properly
    // rather than the connection being torn down on HangUp alone.
    if (hasEvent(events, IOEvent::Readable) || hasEvent(events, IOEvent::HangUp)) {
        onReadable();
        if (state_ == State::Closed) {
            return;
        }
    }

    if (hasEvent(events, IOEvent::Writable)) {
        onWritable();
    }
}

void Connection::onReadable() {
    for (;;) {
        const IOOutcome outcome = readBuffer_.fillFrom(fd_);

        if (outcome.status == IOStatus::Ok) {
            if (onActivity_) {
                onActivity_(fd_);
            }
            if (onInput_) {
                onInput_(*this, readBuffer_);
            }

            // The handler may have closed us: a send() overflow closes
            // immediately, a protocol error requests closeAfterFlush().
            if (state_ == State::Closed) {
                return;
            }
            if (state_ == State::Closing) {
                break; // stop reading; updateInterest() keeps only Writable
            }
            if (readBuffer_.full()) {
                // Nothing in a completely full input buffer could be
                // consumed, so no future read can make progress either --
                // and under level-triggered epoll, leaving Readable
                // registered here would busy-spin. Can't happen with the
                // protocol's max-frame <= buffer-capacity invariant; this
                // guards against a handler that violates it.
                ASYNCNET_LOG_WARN("connection fd=" + std::to_string(fd_) +
                                   ": input buffer full with nothing consumable, closing");
                closeImmediately();
                return;
            }

            applyBackpressureWatermarks();
            if (backpressureActive_) {
                break; // HIGH watermark reached: stop reading for this wakeup
            }
            continue; // drain the socket until EAGAIN, per architecture doc §6
        }
        if (outcome.status == IOStatus::Closed) {
            closeGracefully();
            return;
        }
        if (outcome.status == IOStatus::Error) {
            ASYNCNET_LOG_WARN("connection fd=" + std::to_string(fd_) +
                               ": read error: " + std::strerror(outcome.errnoValue));
            closeImmediately();
            return;
        }
        // WouldBlock: socket drained for this wakeup.
        // NothingToDo: readBuffer_ has no free space right now.
        break;
    }
    updateInterest();
}

void Connection::onWritable() {
    for (;;) {
        const IOOutcome outcome = writeBuffer_.drainTo(fd_);

        if (outcome.status == IOStatus::Ok) {
            applyBackpressureWatermarks();
            continue; // keep draining until EAGAIN or the buffer empties
        }
        if (outcome.status == IOStatus::Error) {
            ASYNCNET_LOG_WARN("connection fd=" + std::to_string(fd_) +
                               ": write error: " + std::strerror(outcome.errnoValue));
            closeImmediately();
            return;
        }
        // WouldBlock: socket's send buffer is full for now.
        // NothingToDo: writeBuffer_ is empty, nothing queued.
        break;
    }

    if (state_ == State::Closing && writeBuffer_.empty()) {
        finalizeClose();
        return;
    }
    updateInterest();
}

bool Connection::send(std::initializer_list<std::string_view> parts) {
    if (state_ == State::Closed) {
        return false;
    }

    std::size_t total = 0;
    for (const std::string_view part : parts) {
        total += part.size();
    }
    if (total > writeBuffer_.freeSpace()) {
        // The explicit overflow policy is close-on-full (architecture doc
        // §4): never a partial response that would corrupt the stream, and
        // never unbounded buffering on behalf of a peer that isn't reading.
        ASYNCNET_LOG_WARN("connection fd=" + std::to_string(fd_) +
                           ": write buffer overflow, closing");
        closeImmediately();
        return false;
    }

    for (const std::string_view part : parts) {
        writeBuffer_.append(part.data(), part.size()); // fits: checked above
    }
    updateInterest(); // ensure Writable is registered for the new bytes
    return true;
}

void Connection::updateInterest() {
    if (state_ == State::Closed) {
        return;
    }

    IOEvent desired = IOEvent::None;
    if (readInterestEnabled_ && !backpressureActive_) {
        desired = desired | IOEvent::Readable;
    }
    if (!writeBuffer_.empty()) {
        desired = desired | IOEvent::Writable;
    }

    if (desired != currentInterest_) {
        loop_.reactor().modifyFd(fd_, desired);
        currentInterest_ = desired;
    }
}

void Connection::applyBackpressureWatermarks() {
    if (!backpressureActive_ && writeBuffer_.size() >= highWatermark_) {
        backpressureActive_ = true;
    } else if (backpressureActive_ && writeBuffer_.size() <= lowWatermark_) {
        backpressureActive_ = false;
    }
}

void Connection::closeAfterFlush() {
    closeGracefully();
}

void Connection::closeForShutdown() {
    closeImmediately();
}

void Connection::closeGracefully() {
    if (state_ != State::Active) {
        return;
    }
    state_ = State::Closing;
    readInterestEnabled_ = false;

    if (writeBuffer_.empty()) {
        finalizeClose();
        return;
    }
    updateInterest();
}

void Connection::closeImmediately() {
    finalizeClose();
}

void Connection::finalizeClose() {
    if (state_ == State::Closed) {
        return;
    }
    state_ = State::Closed;
    loop_.reactor().removeFd(fd_);

    const int fd = fd_;
    ClosedHandler onClosed = onClosed_;
    loop_.post([fd, onClosed = std::move(onClosed)]() {
        // Deferred until the current dispatch batch fully finishes, so the
        // OS can't hand this fd number to a new connection while other
        // handlers in this same batch might still reference it.
        close(fd);
        if (onClosed) {
            onClosed(fd);
        }
    });
}

} // namespace asyncnet
