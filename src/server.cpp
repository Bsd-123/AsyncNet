#include "asyncnet/server.hpp"

#include <algorithm>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "asyncnet/logger.hpp"

namespace asyncnet {

namespace {

ServerConfig validated(ServerConfig config) {
    const std::size_t maxFrame = protocol::kHeaderSize + config.maxPayloadSize;
    if (maxFrame > config.connectionBufferCapacity) {
        throw std::invalid_argument(
            "ServerConfig: a maximum-size frame (" + std::to_string(maxFrame) +
            " bytes) must fit in the connection buffer (" +
            std::to_string(config.connectionBufferCapacity) + " bytes)");
    }
    return config;
}

// Milliseconds to wait for `deadline`, rounded UP: truncating a
// sub-millisecond remainder to 0 would turn the wait into a non-blocking
// poll that busy-spins until the deadline actually passes (see M1's fix).
int millisUntil(std::chrono::steady_clock::time_point deadline,
                std::chrono::steady_clock::time_point now) {
    const auto remaining = deadline - now;
    if (remaining <= std::chrono::steady_clock::duration::zero()) {
        return 0;
    }
    return static_cast<int>(std::chrono::ceil<std::chrono::milliseconds>(remaining).count());
}

// Folds another bound into a poll timeout where -1 means "no bound yet".
int tighter(int current, int candidate) {
    if (candidate < 0) return current;
    if (current < 0) return candidate;
    return std::min(current, candidate);
}

} // namespace

Server::Server(ServerConfig config)
    : config_(validated(std::move(config))),
      parser_(config_.maxPayloadSize),
      application_(inspector_),
      shutdownSignal_(loop_, [this]() { requestShutdown(); }) {
    inspector_.setMessageLogging(config_.logMessages);
    acceptor_.emplace(loop_, config_.port, [this](int fd) { onNewConnection(fd); });
    boundPort_ = acceptor_->boundPort();
    if (config_.idleTimeout) {
        idleTimeout_.emplace(*config_.idleTimeout);
    }
    if (config_.metricsInterval) {
        nextMetricsReport_ = Clock::now() + *config_.metricsInterval;
    }
}

void Server::run() {
    while (!loop_.stopRequested()) {
        runOnce();
    }
}

void Server::runOnce(int maxWaitMs) {
    const auto now = Clock::now();
    int timeoutMs = maxWaitMs < 0 ? -1 : maxWaitMs;
    if (idleTimeout_) {
        timeoutMs = tighter(timeoutMs, idleTimeout_->nextPollTimeoutMs(now));
    }
    if (config_.metricsInterval) {
        timeoutMs = tighter(timeoutMs, millisUntil(nextMetricsReport_, now));
    }
    if (shuttingDown_) {
        timeoutMs = tighter(timeoutMs, millisUntil(shutdownDeadline_, now));
    }

    loop_.runOnce(timeoutMs);

    if (idleTimeout_) {
        idleTimeout_->checkExpired([this](int fd) {
            ASYNCNET_LOG_INFO("connection fd=" + std::to_string(fd) +
                               ": idle timeout, closing");
            const auto it = connections_.find(fd);
            if (it != connections_.end()) {
                it->second->closeAfterFlush();
            }
        });
    }

    reportMetricsIfDue(Clock::now());

    if (shuttingDown_) {
        if (connections_.empty()) {
            completeShutdown();
        } else if (Clock::now() >= shutdownDeadline_) {
            ASYNCNET_LOG_INFO("shutdown grace period elapsed, force-closing " +
                               std::to_string(connections_.size()) +
                               " remaining connection(s)");
            forceCloseRemainingConnections();
            // Not stopping yet: the close actions just queued need the
            // *next* loop_.runOnce() to actually flush (close the fds,
            // erase from connections_) before it's safe to exit the loop.
        }
    }
}

void Server::requestShutdown() {
    if (shuttingDown_) {
        return;
    }
    shuttingDown_ = true;
    shutdownDeadline_ = Clock::now() + config_.shutdownGracePeriod;

    ASYNCNET_LOG_INFO("shutdown requested: no longer accepting new connections, "
                       "flushing up to " +
                       std::to_string(config_.shutdownGracePeriod.count()) + "ms");

    // Stop accepting immediately (M1 plan step 9): destroying the Acceptor
    // closes and deregisters the listen socket right away.
    acceptor_.reset();
}

void Server::completeShutdown() {
    if (loop_.stopRequested()) {
        return;
    }
    ASYNCNET_LOG_INFO("shutdown complete. final metrics:\n" +
                       formatSnapshot(inspector_.snapshot()));
    loop_.stop();
}

void Server::forceCloseRemainingConnections() {
    for (auto& [fd, connection] : connections_) {
        connection->closeForShutdown();
    }
}

void Server::reportMetricsIfDue(Clock::time_point now) {
    if (!config_.metricsInterval || now < nextMetricsReport_) {
        return;
    }
    ASYNCNET_LOG_INFO("metrics: connections=" + std::to_string(connections_.size()) + " " +
                       formatSnapshotLine(inspector_.snapshot()));
    // Scheduled from now rather than from the missed deadline, so a long
    // stall produces one late report instead of a burst of catch-up reports.
    nextMetricsReport_ = now + *config_.metricsInterval;
}

void Server::onNewConnection(int fd) {
    connections_[fd] = std::make_unique<Connection>(
        loop_, fd,
        [this](Connection& connection, RingBuffer& input) { onInput(connection, input); },
        [this](int closedFd) { onConnectionClosed(closedFd); },
        config_.connectionBufferCapacity,
        [this](int activeFd) { onConnectionActivity(activeFd); });

    if (idleTimeout_) {
        idleTimeout_->recordActivity(fd);
    }
}

// The per-message pipeline: parse -> inspect -> handle -> enqueue response
// (architecture doc §3). Runs right after each successful read, over every
// complete frame now in the input buffer; a trailing partial frame stays
// buffered until the rest arrives.
void Server::onInput(Connection& connection, RingBuffer& input) {
    const auto readCompletedAt = Clock::now();
    protocol::Message request; // reused across this batch's frames

    for (;;) {
        const ParseResult result = parser_.parse(input, request);

        if (result.status == ParseStatus::NeedMoreData) {
            return;
        }
        if (result.status == ParseStatus::PayloadTooLarge) {
            // The stream can't be resynchronized past an unusable length, so
            // explain and hang up -- flushing the explanation first.
            inspector_.recordProtocolError();
            const std::string reason =
                "payload length " + std::to_string(result.announcedPayloadLength) +
                " exceeds maximum " + std::to_string(parser_.maxPayloadSize());
            ASYNCNET_LOG_WARN("connection fd=" + std::to_string(connection.fd()) +
                               ": protocol error: " + reason + ", closing");
            sendMessage(connection, {protocol::wire(protocol::MessageType::Error), reason});
            connection.closeAfterFlush();
            return;
        }

        inspector_.recordInbound(connection.fd(), request);
        const protocol::Message response = application_.handle(request);
        if (!sendMessage(connection, response)) {
            return; // write-buffer overflow: the connection has been closed
        }
        inspector_.recordLatency(Clock::now() - readCompletedAt);
    }
}

bool Server::sendMessage(Connection& connection, const protocol::Message& message) {
    const protocol::EncodedHeader header = protocol::encodeHeader(
        message.type, static_cast<std::uint32_t>(message.payload.size()));
    if (!connection.send({std::string_view(header.data(), header.size()), message.payload})) {
        return false;
    }
    inspector_.recordOutbound(connection.fd(), message.type, message.frameSize());
    return true;
}

void Server::onConnectionClosed(int fd) {
    if (idleTimeout_) {
        idleTimeout_->remove(fd);
    }
    connections_.erase(fd);
}

void Server::onConnectionActivity(int fd) {
    if (idleTimeout_) {
        idleTimeout_->recordActivity(fd);
    }
}

} // namespace asyncnet
