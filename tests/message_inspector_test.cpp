#include "asyncnet/message_inspector.hpp"

#include <chrono>
#include <string>

#include <gtest/gtest.h>

using asyncnet::InspectorSnapshot;
using asyncnet::MessageInspector;
using asyncnet::TypeSlot;
using asyncnet::protocol::Message;
using asyncnet::protocol::MessageType;
using asyncnet::protocol::kHeaderSize;
using asyncnet::protocol::wire;
using namespace std::chrono_literals;

namespace {

Message makeMessage(MessageType type, std::string payload) {
    return Message{wire(type), std::move(payload)};
}

const asyncnet::TypeStats& in(const InspectorSnapshot& s, TypeSlot slot) {
    return s.inByType[static_cast<std::size_t>(slot)];
}

const asyncnet::TypeStats& out(const InspectorSnapshot& s, TypeSlot slot) {
    return s.outByType[static_cast<std::size_t>(slot)];
}

} // namespace

TEST(MessageInspector, CountsMessagesAndWholeFrameBytesPerType) {
    MessageInspector inspector;
    inspector.recordInbound(7, makeMessage(MessageType::Echo, "hello"));
    inspector.recordInbound(7, makeMessage(MessageType::Echo, "hi"));
    inspector.recordInbound(8, makeMessage(MessageType::Ping, ""));

    const auto s = inspector.snapshot();
    EXPECT_EQ(s.messagesIn, 3u);
    EXPECT_EQ(s.bytesIn, 3 * kHeaderSize + 5 + 2);
    EXPECT_EQ(in(s, TypeSlot::Echo).messages, 2u);
    EXPECT_EQ(in(s, TypeSlot::Echo).bytes, 2 * kHeaderSize + 7);
    EXPECT_EQ(in(s, TypeSlot::Ping).messages, 1u);
    EXPECT_EQ(in(s, TypeSlot::Ping).bytes, kHeaderSize);
    EXPECT_EQ(in(s, TypeSlot::Stats).messages, 0u);
}

TEST(MessageInspector, UnrecognizedTypesShareOneUnknownSlot) {
    MessageInspector inspector;
    inspector.recordInbound(1, Message{42, "x"});
    inspector.recordInbound(1, Message{0x1234, ""});

    const auto s = inspector.snapshot();
    EXPECT_EQ(in(s, TypeSlot::Unknown).messages, 2u);
    EXPECT_EQ(s.messagesIn, 2u);
}

TEST(MessageInspector, TracksOutboundAndProtocolErrorsSeparately) {
    MessageInspector inspector;
    inspector.recordOutbound(3, wire(MessageType::Pong), kHeaderSize + 4);
    inspector.recordOutbound(3, wire(MessageType::Error), kHeaderSize + 10);
    inspector.recordProtocolError();

    const auto s = inspector.snapshot();
    EXPECT_EQ(s.messagesIn, 0u);
    EXPECT_EQ(s.messagesOut, 2u);
    EXPECT_EQ(s.bytesOut, 2 * kHeaderSize + 14);
    EXPECT_EQ(out(s, TypeSlot::Pong).messages, 1u);
    EXPECT_EQ(out(s, TypeSlot::Error).bytes, kHeaderSize + 10);
    EXPECT_EQ(s.protocolErrors, 1u);
}

TEST(MessageInspector, SnapshotIncludesLatencySummary) {
    MessageInspector inspector;
    inspector.recordLatency(1000ns);
    inspector.recordLatency(3000ns);

    const auto s = inspector.snapshot();
    EXPECT_EQ(s.latencySamples, 2u);
    EXPECT_EQ(s.latencyMin, 1000ns);
    EXPECT_EQ(s.latencyMax, 3000ns);
    EXPECT_EQ(s.latencyMean, 2000ns);
    EXPECT_GE(s.latencyP99, 3000ns);
}

TEST(MessageInspector, FormatSnapshotListsTotalsAndOnlyTypesSeen) {
    MessageInspector inspector;
    inspector.recordInbound(1, makeMessage(MessageType::Echo, "abc"));
    inspector.recordOutbound(1, wire(MessageType::Echo), kHeaderSize + 3);

    const std::string text = asyncnet::formatSnapshot(inspector.snapshot());
    EXPECT_NE(text.find("messages_in=1\n"), std::string::npos) << text;
    EXPECT_NE(text.find("bytes_in=9\n"), std::string::npos) << text;
    EXPECT_NE(text.find("in.ECHO.messages=1\n"), std::string::npos) << text;
    EXPECT_NE(text.find("out.ECHO.bytes=9\n"), std::string::npos) << text;
    EXPECT_NE(text.find("latency_p99_ns="), std::string::npos) << text;
    EXPECT_EQ(text.find("in.PING"), std::string::npos) << "unseen types are omitted:\n" << text;
}

TEST(MessageInspector, FormatSnapshotLineIsASingleLine) {
    MessageInspector inspector;
    inspector.recordInbound(1, makeMessage(MessageType::Ping, ""));

    const std::string line = asyncnet::formatSnapshotLine(inspector.snapshot());
    EXPECT_EQ(line.find('\n'), std::string::npos);
    EXPECT_NE(line.find("msgs_in=1"), std::string::npos) << line;
}
