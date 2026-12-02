#include "asyncnet/frame_parser.hpp"

#include <string>
#include <vector>

#include <gtest/gtest.h>

using asyncnet::FrameParser;
using asyncnet::ParseStatus;
using asyncnet::RingBuffer;
using asyncnet::protocol::Message;
using asyncnet::protocol::encodeFrame;
using asyncnet::protocol::kHeaderSize;

namespace {

void appendAll(RingBuffer& rb, const std::string& bytes) {
    ASSERT_EQ(rb.append(bytes.data(), bytes.size()), bytes.size());
}

// Moves the ring buffer's head to `offset` while leaving it empty, so the
// next append starts there and wraps once it passes the physical end.
void advanceHeadTo(RingBuffer& rb, std::size_t offset) {
    const std::string filler(offset, 'x');
    appendAll(rb, filler);
    rb.consume(offset);
    ASSERT_TRUE(rb.empty());
}

std::vector<Message> parseAll(const FrameParser& parser, RingBuffer& rb) {
    std::vector<Message> messages;
    Message msg;
    while (parser.parse(rb, msg).status == ParseStatus::Complete) {
        messages.push_back(msg);
    }
    return messages;
}

} // namespace

TEST(FrameParser, ParsesOneCompleteFrameAndConsumesIt) {
    RingBuffer rb(256);
    appendAll(rb, encodeFrame(1, "hello"));

    FrameParser parser;
    Message msg;
    const auto result = parser.parse(rb, msg);

    EXPECT_EQ(result.status, ParseStatus::Complete);
    EXPECT_EQ(msg.type, 1u);
    EXPECT_EQ(msg.payload, "hello");
    EXPECT_TRUE(rb.empty());
}

TEST(FrameParser, PartialHeaderConsumesNothing) {
    const std::string frame = encodeFrame(1, "abc");
    FrameParser parser;

    for (std::size_t n = 0; n < kHeaderSize; ++n) {
        RingBuffer rb(256);
        appendAll(rb, frame.substr(0, n));

        Message msg;
        EXPECT_EQ(parser.parse(rb, msg).status, ParseStatus::NeedMoreData) << "n=" << n;
        EXPECT_EQ(rb.size(), n) << "partial header bytes must stay buffered";
    }
}

TEST(FrameParser, PartialPayloadConsumesNothingUntilComplete) {
    const std::string frame = encodeFrame(2, "0123456789");
    RingBuffer rb(256);
    FrameParser parser;
    Message msg;

    appendAll(rb, frame.substr(0, kHeaderSize + 4)); // header + 4 of 10 payload bytes
    const auto partial = parser.parse(rb, msg);
    EXPECT_EQ(partial.status, ParseStatus::NeedMoreData);
    EXPECT_EQ(partial.announcedPayloadLength, 10u);
    EXPECT_EQ(rb.size(), kHeaderSize + 4);

    appendAll(rb, frame.substr(kHeaderSize + 4));
    EXPECT_EQ(parser.parse(rb, msg).status, ParseStatus::Complete);
    EXPECT_EQ(msg.payload, "0123456789");
    EXPECT_TRUE(rb.empty());
}

TEST(FrameParser, MultipleFramesInOneBufferAreExtractedInOrder) {
    RingBuffer rb(256);
    appendAll(rb, encodeFrame(1, "first") + encodeFrame(2, "") + encodeFrame(4, "third") +
                      encodeFrame(1, "four").substr(0, 3)); // trailing partial header

    FrameParser parser;
    const auto messages = parseAll(parser, rb);

    ASSERT_EQ(messages.size(), 3u);
    EXPECT_EQ(messages[0].type, 1u);
    EXPECT_EQ(messages[0].payload, "first");
    EXPECT_EQ(messages[1].type, 2u);
    EXPECT_EQ(messages[1].payload, "");
    EXPECT_EQ(messages[2].type, 4u);
    EXPECT_EQ(messages[2].payload, "third");
    EXPECT_EQ(rb.size(), 3u); // only the trailing fragment is left behind
}

TEST(FrameParser, ZeroLengthPayloadIsAValidFrame) {
    RingBuffer rb(64);
    appendAll(rb, encodeFrame(2, ""));

    FrameParser parser;
    Message msg;
    msg.payload = "stale"; // must be overwritten, not appended to

    EXPECT_EQ(parser.parse(rb, msg).status, ParseStatus::Complete);
    EXPECT_EQ(msg.type, 2u);
    EXPECT_TRUE(msg.payload.empty());
    EXPECT_TRUE(rb.empty());
}

TEST(FrameParser, PayloadExactlyAtMaximumIsAccepted) {
    FrameParser parser(100);
    RingBuffer rb(parser.maxFrameSize());
    appendAll(rb, encodeFrame(1, std::string(100, 'm')));

    Message msg;
    EXPECT_EQ(parser.parse(rb, msg).status, ParseStatus::Complete);
    EXPECT_EQ(msg.payload.size(), 100u);
}

TEST(FrameParser, PayloadOverMaximumIsRejectedFromHeaderAlone) {
    FrameParser parser(100);
    RingBuffer rb(256);
    // Only the header is present: the parser must not wait for 101 payload
    // bytes before deciding, and must leave the buffer untouched.
    appendAll(rb, encodeFrame(1, std::string(101, 'm')).substr(0, kHeaderSize));

    Message msg;
    const auto result = parser.parse(rb, msg);
    EXPECT_EQ(result.status, ParseStatus::PayloadTooLarge);
    EXPECT_EQ(result.announcedPayloadLength, 101u);
    EXPECT_EQ(rb.size(), kHeaderSize);
}

TEST(FrameParser, FrameSpanningWrapAroundIsReassembled) {
    RingBuffer rb(32);
    advanceHeadTo(rb, 20); // 12 bytes to the physical end, then wraps
    appendAll(rb, encodeFrame(1, "0123456789")); // 16 bytes: payload crosses the wrap

    FrameParser parser;
    Message msg;
    ASSERT_EQ(parser.parse(rb, msg).status, ParseStatus::Complete);
    EXPECT_EQ(msg.payload, "0123456789");
    EXPECT_TRUE(rb.empty());
}

TEST(FrameParser, HeaderSpanningWrapAroundIsDecoded) {
    RingBuffer rb(32);
    advanceHeadTo(rb, 29); // only 3 of the 6 header bytes fit before the wrap
    appendAll(rb, encodeFrame(0x0102, "xyz"));

    FrameParser parser;
    Message msg;
    ASSERT_EQ(parser.parse(rb, msg).status, ParseStatus::Complete);
    EXPECT_EQ(msg.type, 0x0102u);
    EXPECT_EQ(msg.payload, "xyz");
}

TEST(FrameParser, ByteAtATimeFeedingYieldsSameMessagesAsOneShot) {
    const std::string stream = encodeFrame(1, "alpha") + encodeFrame(2, "") +
                               encodeFrame(1, std::string(40, 'z')) + encodeFrame(4, "omega");
    FrameParser parser;

    RingBuffer oneShot(256);
    appendAll(oneShot, stream);
    const auto expected = parseAll(parser, oneShot);
    ASSERT_EQ(expected.size(), 4u);

    // Small capacity forces repeated wrap-around as bytes trickle in.
    RingBuffer trickle(64);
    std::vector<Message> actual;
    for (const char byte : stream) {
        ASSERT_EQ(trickle.append(&byte, 1), 1u);
        for (auto& msg : parseAll(parser, trickle)) {
            actual.push_back(std::move(msg));
        }
    }

    ASSERT_EQ(actual.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(actual[i].type, expected[i].type) << "message " << i;
        EXPECT_EQ(actual[i].payload, expected[i].payload) << "message " << i;
    }
    EXPECT_TRUE(trickle.empty());
}
