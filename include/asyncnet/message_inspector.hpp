#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

#include "asyncnet/latency_histogram.hpp"
#include "asyncnet/protocol.hpp"

namespace asyncnet {

// Per-message-type counters. Types are tracked in a fixed set of slots --
// one per known protocol type plus a single UNKNOWN slot -- rather than per
// raw u16 value, so a client cycling through arbitrary types can't grow the
// inspector's memory or bloat the STATS reply.
enum class TypeSlot : std::size_t {
    Echo, Ping, Pong, Stats, StatsReply, Error, Unknown, Count_,
};

inline constexpr std::size_t kTypeSlotCount = static_cast<std::size_t>(TypeSlot::Count_);

TypeSlot typeSlotFor(std::uint16_t wireType);
const char* typeSlotName(TypeSlot slot);

struct TypeStats {
    std::uint64_t messages = 0;
    std::uint64_t bytes = 0; // whole frames, header included
};

// Plain value copy of the inspector's state at one moment.
struct InspectorSnapshot {
    std::uint64_t messagesIn = 0;
    std::uint64_t bytesIn = 0;
    std::uint64_t messagesOut = 0;
    std::uint64_t bytesOut = 0;
    std::uint64_t protocolErrors = 0;
    std::array<TypeStats, kTypeSlotCount> inByType{};
    std::array<TypeStats, kTypeSlotCount> outByType{};

    std::uint64_t latencySamples = 0;
    std::chrono::nanoseconds latencyMin{0};
    std::chrono::nanoseconds latencyMean{0};
    std::chrono::nanoseconds latencyP50{0};
    std::chrono::nanoseconds latencyP95{0};
    std::chrono::nanoseconds latencyP99{0};
    std::chrono::nanoseconds latencyMax{0};
};

// Observes parsed application-level messages (architecture doc §8) -- not
// raw packets. Owned by the server instance that owns the EventLoop, never
// a global or singleton; single-threaded, so plain integers, no atomics. At
// M4 each Worker owns its own inspector and aggregation happens only when a
// reporter asks for a snapshot.
class MessageInspector {
public:
    // `connectionId` is used only for the optional per-message log line.
    void recordInbound(int connectionId, const protocol::Message& message);
    void recordOutbound(int connectionId, std::uint16_t type, std::size_t frameBytes);
    void recordProtocolError();
    // Server-side handling latency: from the read that completed a frame to
    // that frame's response being enqueued for writing.
    void recordLatency(std::chrono::nanoseconds latency);

    // Optional per-message logging (off by default): one INFO line per
    // message in each direction.
    void setMessageLogging(bool enabled) { messageLogging_ = enabled; }
    bool messageLogging() const { return messageLogging_; }

    InspectorSnapshot snapshot() const;

private:
    std::uint64_t messagesIn_ = 0;
    std::uint64_t bytesIn_ = 0;
    std::uint64_t messagesOut_ = 0;
    std::uint64_t bytesOut_ = 0;
    std::uint64_t protocolErrors_ = 0;
    std::array<TypeStats, kTypeSlotCount> inByType_{};
    std::array<TypeStats, kTypeSlotCount> outByType_{};
    LatencyHistogram latency_;
    bool messageLogging_ = false;
};

// Multi-line `key=value` rendering: the STATS_REPLY payload and the
// shutdown summary. Per-type lines appear only for types actually seen.
std::string formatSnapshot(const InspectorSnapshot& snapshot);

// Compact single-line rendering for the periodic metrics log.
std::string formatSnapshotLine(const InspectorSnapshot& snapshot);

} // namespace asyncnet
