#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace asyncnet::protocol {

// Wire format (M2 plan, "Wire Format"): a fixed 6-byte header followed by
// the payload, all integers big-endian.
//
//   [u32 payload length][u16 type][payload ...]
//
// The length counts payload bytes only, never the header.
inline constexpr std::size_t kHeaderSize = 6;
inline constexpr std::size_t kDefaultMaxPayloadSize = 32 * 1024;

enum class MessageType : std::uint16_t {
    Echo = 1,
    Ping = 2,
    Pong = 3,
    Stats = 4,
    StatsReply = 5,
    Error = 0xFFFF,
};

constexpr std::uint16_t wire(MessageType type) {
    return static_cast<std::uint16_t>(type);
}

// One parsed application-level message. The type is kept as the raw wire
// value rather than a MessageType, because a client can send any u16 and
// the server must still be able to name, count, and reject unknown ones.
struct Message {
    std::uint16_t type = 0;
    std::string payload; // binary-safe: may contain any bytes, including '\0'

    std::size_t frameSize() const { return kHeaderSize + payload.size(); }
};

struct FrameHeader {
    std::uint32_t payloadLength = 0;
    std::uint16_t type = 0;
};

using EncodedHeader = std::array<char, kHeaderSize>;

// Explicit byte-by-byte big-endian encoding: never memcpy a host-order
// integer onto the wire, and never rely on struct layout or packing.
inline EncodedHeader encodeHeader(std::uint16_t type, std::uint32_t payloadLength) {
    EncodedHeader out{};
    out[0] = static_cast<char>((payloadLength >> 24) & 0xFF);
    out[1] = static_cast<char>((payloadLength >> 16) & 0xFF);
    out[2] = static_cast<char>((payloadLength >> 8) & 0xFF);
    out[3] = static_cast<char>(payloadLength & 0xFF);
    out[4] = static_cast<char>((type >> 8) & 0xFF);
    out[5] = static_cast<char>(type & 0xFF);
    return out;
}

// `bytes` must point at exactly kHeaderSize readable bytes.
inline FrameHeader decodeHeader(const char* bytes) {
    const auto b = [bytes](std::size_t i) {
        return static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[i]));
    };
    FrameHeader header;
    header.payloadLength = (b(0) << 24) | (b(1) << 16) | (b(2) << 8) | b(3);
    header.type = static_cast<std::uint16_t>((b(4) << 8) | b(5));
    return header;
}

// Header + payload as one contiguous byte string. Convenient for clients and
// tests; the server's send path writes header and payload without
// concatenating them first.
inline std::string encodeFrame(std::uint16_t type, std::string_view payload) {
    if (payload.size() > UINT32_MAX) {
        throw std::length_error("encodeFrame: payload exceeds u32 length field");
    }
    const EncodedHeader header =
        encodeHeader(type, static_cast<std::uint32_t>(payload.size()));
    std::string frame;
    frame.reserve(kHeaderSize + payload.size());
    frame.append(header.data(), header.size());
    frame.append(payload);
    return frame;
}

inline const char* messageTypeName(std::uint16_t type) {
    switch (static_cast<MessageType>(type)) {
        case MessageType::Echo:       return "ECHO";
        case MessageType::Ping:       return "PING";
        case MessageType::Pong:       return "PONG";
        case MessageType::Stats:      return "STATS";
        case MessageType::StatsReply: return "STATS_REPLY";
        case MessageType::Error:      return "ERROR";
    }
    return "UNKNOWN";
}

} // namespace asyncnet::protocol
