#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <unordered_map>

#include "asyncnet/acceptor.hpp"
#include "asyncnet/application_handler.hpp"
#include "asyncnet/connection.hpp"
#include "asyncnet/event_loop.hpp"
#include "asyncnet/frame_parser.hpp"
#include "asyncnet/idle_timeout_manager.hpp"
#include "asyncnet/message_inspector.hpp"
#include "asyncnet/protocol.hpp"
#include "asyncnet/shutdown_signal.hpp"

namespace asyncnet {

struct ServerConfig {
    std::uint16_t port = 9000; // 0 = let the OS pick (see Server::boundPort())
    // Close connections that send nothing for this long. nullopt = never.
    std::optional<std::chrono::milliseconds> idleTimeout;
    // How long graceful shutdown waits for in-flight writes before force-closing.
    std::chrono::milliseconds shutdownGracePeriod{5000};
    // Log a one-line metrics snapshot this often. nullopt = no periodic log
    // (the shutdown summary and STATS requests still work).
    std::optional<std::chrono::milliseconds> metricsInterval;
    std::size_t maxPayloadSize = protocol::kDefaultMaxPayloadSize;
    // Per-connection read and write buffer size. Must hold at least one
    // maximum-size frame (header + maxPayloadSize), or a legal frame could
    // never be completed.
    std::size_t connectionBufferCapacity = Connection::kDefaultBufferCapacity;
    bool logMessages = false; // one INFO line per message (MessageInspector)
};

// The M2 server: the M1 engine (EventLoop, Acceptor, Connection,
// backpressure, idle timeout, graceful shutdown) carrying the length-
// prefixed binary protocol. Every complete frame flows through
// parse -> inspect -> handle -> enqueue response (architecture doc §3).
//
// Owns exactly one EventLoop and the MessageInspector whose counters belong
// to it (architecture doc §8) -- never global state.
class Server {
public:
    // Throws std::invalid_argument if the config can't work (a maximum-size
    // frame wouldn't fit in a connection buffer).
    explicit Server(ServerConfig config);

    // Runs until graceful shutdown completes.
    void run();

    // One poll cycle, plus the idle-timeout, metrics-report, and shutdown
    // sweeps. run() is this in a loop; exposed so tests (and embedding
    // callers) can drive bounded cycles. `maxWaitMs` additionally caps how
    // long this cycle may block (-1 = no extra cap).
    void runOnce(int maxWaitMs = -1);

    // Stops accepting immediately and starts the bounded grace-period
    // flush-then-close sequence. Also what SIGINT/SIGTERM trigger.
    void requestShutdown();

    std::uint16_t boundPort() const { return boundPort_; }
    EventLoop& loop() { return loop_; }
    const MessageInspector& inspector() const { return inspector_; }
    std::size_t connectionCount() const { return connections_.size(); }

private:
    using Clock = std::chrono::steady_clock;

    void onNewConnection(int fd);
    void onInput(Connection& connection, RingBuffer& input);
    bool sendMessage(Connection& connection, const protocol::Message& message);
    void onConnectionClosed(int fd);
    void onConnectionActivity(int fd);
    void forceCloseRemainingConnections();
    void reportMetricsIfDue(Clock::time_point now);
    void completeShutdown();

    ServerConfig config_;
    EventLoop loop_;
    MessageInspector inspector_;
    FrameParser parser_;
    ApplicationHandler application_;
    std::optional<Acceptor> acceptor_;
    std::optional<IdleTimeoutManager> idleTimeout_;
    std::unordered_map<int, std::unique_ptr<Connection>> connections_;
    ShutdownSignal shutdownSignal_;
    std::uint16_t boundPort_ = 0;

    bool shuttingDown_ = false;
    Clock::time_point shutdownDeadline_{}; // valid only once shuttingDown_ is true
    Clock::time_point nextMetricsReport_{}; // valid only if config_.metricsInterval
};

} // namespace asyncnet
