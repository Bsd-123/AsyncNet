#include "asyncnet/protocol.hpp"

#include <cstdint>
#include <string>

#include <gtest/gtest.h>

namespace protocol = asyncnet::protocol;

TEST(Protocol, HeaderIsBigEndianLengthThenType) {
    const auto header = protocol::encodeHeader(0x0A0B, 0x01020304);
    EXPECT_EQ(static_cast<unsigned char>(header[0]), 0x01);
    EXPECT_EQ(static_cast<unsigned char>(header[1]), 0x02);
    EXPECT_EQ(static_cast<unsigned char>(header[2]), 0x03);
    EXPECT_EQ(static_cast<unsigned char>(header[3]), 0x04);
    EXPECT_EQ(static_cast<unsigned char>(header[4]), 0x0A);
    EXPECT_EQ(static_cast<unsigned char>(header[5]), 0x0B);
}

TEST(Protocol, HeaderRoundTripsBoundaryValues) {
    // High bits set in every byte position catch sign-extension bugs from
    // treating header bytes as (signed) char during decode.
    const std::uint32_t lengths[] = {0u, 1u, 255u, 256u, 32u * 1024u, 0x80808080u, UINT32_MAX};
    const std::uint16_t types[] = {0u, 1u, 0x00FFu, 0x8000u, 0xFFFFu};

    for (const std::uint32_t length : lengths) {
        for (const std::uint16_t type : types) {
            const auto encoded = protocol::encodeHeader(type, length);
            const auto decoded = protocol::decodeHeader(encoded.data());
            EXPECT_EQ(decoded.payloadLength, length);
            EXPECT_EQ(decoded.type, type);
        }
    }
}

TEST(Protocol, EncodeFrameIsHeaderFollowedByPayload) {
    const std::string payload("a\0b", 3); // binary-safe, embedded NUL
    const std::string frame = protocol::encodeFrame(protocol::wire(protocol::MessageType::Echo), payload);

    ASSERT_EQ(frame.size(), protocol::kHeaderSize + payload.size());
    const auto header = protocol::decodeHeader(frame.data());
    EXPECT_EQ(header.payloadLength, 3u);
    EXPECT_EQ(header.type, 1u);
    EXPECT_EQ(frame.substr(protocol::kHeaderSize), payload);
}

TEST(Protocol, MessageTypeNamesCoverKnownAndUnknownTypes) {
    using protocol::MessageType;
    using protocol::wire;
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::Echo)), "ECHO");
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::Ping)), "PING");
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::Pong)), "PONG");
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::Stats)), "STATS");
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::StatsReply)), "STATS_REPLY");
    EXPECT_STREQ(protocol::messageTypeName(wire(MessageType::Error)), "ERROR");
    EXPECT_STREQ(protocol::messageTypeName(42), "UNKNOWN");
}
