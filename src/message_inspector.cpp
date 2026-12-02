#include "asyncnet/message_inspector.hpp"

#include <string>

#include "asyncnet/logger.hpp"

namespace asyncnet {

TypeSlot typeSlotFor(std::uint16_t wireType) {
    using protocol::MessageType;
    switch (static_cast<MessageType>(wireType)) {
        case MessageType::Echo:       return TypeSlot::Echo;
        case MessageType::Ping:       return TypeSlot::Ping;
        case MessageType::Pong:       return TypeSlot::Pong;
        case MessageType::Stats:      return TypeSlot::Stats;
        case MessageType::StatsReply: return TypeSlot::StatsReply;
        case MessageType::Error:      return TypeSlot::Error;
    }
    return TypeSlot::Unknown;
}

const char* typeSlotName(TypeSlot slot) {
    switch (slot) {
        case TypeSlot::Echo:       return "ECHO";
        case TypeSlot::Ping:       return "PING";
        case TypeSlot::Pong:       return "PONG";
        case TypeSlot::Stats:      return "STATS";
        case TypeSlot::StatsReply: return "STATS_REPLY";
        case TypeSlot::Error:      return "ERROR";
        case TypeSlot::Unknown:    return "UNKNOWN";
        case TypeSlot::Count_:     break;
    }
    return "UNKNOWN";
}

namespace {

TypeStats& slotOf(std::array<TypeStats, kTypeSlotCount>& stats, std::uint16_t wireType) {
    return stats[static_cast<std::size_t>(typeSlotFor(wireType))];
}

} // namespace

void MessageInspector::recordInbound(int connectionId, const protocol::Message& message) {
    const std::size_t frameBytes = message.frameSize();
    ++messagesIn_;
    bytesIn_ += frameBytes;
    TypeStats& stats = slotOf(inByType_, message.type);
    ++stats.messages;
    stats.bytes += frameBytes;

    if (messageLogging_) {
        ASYNCNET_LOG_INFO("conn=" + std::to_string(connectionId) + " <- " +
                           protocol::messageTypeName(message.type) + " (type=" +
                           std::to_string(message.type) + ", " +
                           std::to_string(message.payload.size()) + " payload bytes)");
    }
}

void MessageInspector::recordOutbound(int connectionId, std::uint16_t type,
                                      std::size_t frameBytes) {
    ++messagesOut_;
    bytesOut_ += frameBytes;
    TypeStats& stats = slotOf(outByType_, type);
    ++stats.messages;
    stats.bytes += frameBytes;

    if (messageLogging_) {
        ASYNCNET_LOG_INFO("conn=" + std::to_string(connectionId) + " -> " +
                           protocol::messageTypeName(type) + " (" +
                           std::to_string(frameBytes - protocol::kHeaderSize) +
                           " payload bytes)");
    }
}

void MessageInspector::recordProtocolError() {
    ++protocolErrors_;
}

void MessageInspector::recordLatency(std::chrono::nanoseconds latency) {
    latency_.record(latency);
}

InspectorSnapshot MessageInspector::snapshot() const {
    InspectorSnapshot s;
    s.messagesIn = messagesIn_;
    s.bytesIn = bytesIn_;
    s.messagesOut = messagesOut_;
    s.bytesOut = bytesOut_;
    s.protocolErrors = protocolErrors_;
    s.inByType = inByType_;
    s.outByType = outByType_;
    s.latencySamples = latency_.count();
    s.latencyMin = latency_.min();
    s.latencyMean = latency_.mean();
    s.latencyP50 = latency_.percentile(50.0);
    s.latencyP95 = latency_.percentile(95.0);
    s.latencyP99 = latency_.percentile(99.0);
    s.latencyMax = latency_.max();
    return s;
}

namespace {

void appendLine(std::string& out, const std::string& key, std::uint64_t value) {
    out += key;
    out += '=';
    out += std::to_string(value);
    out += '\n';
}

void appendTypeLines(std::string& out, const char* direction,
                     const std::array<TypeStats, kTypeSlotCount>& stats) {
    for (std::size_t i = 0; i < kTypeSlotCount; ++i) {
        if (stats[i].messages == 0) {
            continue;
        }
        const std::string prefix =
            std::string(direction) + '.' + typeSlotName(static_cast<TypeSlot>(i));
        appendLine(out, prefix + ".messages", stats[i].messages);
        appendLine(out, prefix + ".bytes", stats[i].bytes);
    }
}

} // namespace

std::string formatSnapshot(const InspectorSnapshot& s) {
    std::string out;
    appendLine(out, "messages_in", s.messagesIn);
    appendLine(out, "bytes_in", s.bytesIn);
    appendLine(out, "messages_out", s.messagesOut);
    appendLine(out, "bytes_out", s.bytesOut);
    appendLine(out, "protocol_errors", s.protocolErrors);
    appendTypeLines(out, "in", s.inByType);
    appendTypeLines(out, "out", s.outByType);
    appendLine(out, "latency_samples", s.latencySamples);
    appendLine(out, "latency_min_ns", static_cast<std::uint64_t>(s.latencyMin.count()));
    appendLine(out, "latency_mean_ns", static_cast<std::uint64_t>(s.latencyMean.count()));
    appendLine(out, "latency_p50_ns", static_cast<std::uint64_t>(s.latencyP50.count()));
    appendLine(out, "latency_p95_ns", static_cast<std::uint64_t>(s.latencyP95.count()));
    appendLine(out, "latency_p99_ns", static_cast<std::uint64_t>(s.latencyP99.count()));
    appendLine(out, "latency_max_ns", static_cast<std::uint64_t>(s.latencyMax.count()));
    return out;
}

std::string formatSnapshotLine(const InspectorSnapshot& s) {
    return "msgs_in=" + std::to_string(s.messagesIn) +
           " bytes_in=" + std::to_string(s.bytesIn) +
           " msgs_out=" + std::to_string(s.messagesOut) +
           " bytes_out=" + std::to_string(s.bytesOut) +
           " protocol_errors=" + std::to_string(s.protocolErrors) +
           " latency_p50_ns=" + std::to_string(s.latencyP50.count()) +
           " latency_p99_ns=" + std::to_string(s.latencyP99.count());
}

} // namespace asyncnet
