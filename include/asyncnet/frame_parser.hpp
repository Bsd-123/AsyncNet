#pragma once

#include <cstddef>
#include <cstdint>

#include "asyncnet/protocol.hpp"
#include "asyncnet/ring_buffer.hpp"

namespace asyncnet {

enum class ParseStatus {
    Complete,        // one message extracted into `out` and consumed from the buffer
    NeedMoreData,    // partial header or payload: nothing consumed
    PayloadTooLarge, // header announces more than the configured maximum
};

struct ParseResult {
    ParseStatus status = ParseStatus::NeedMoreData;
    // The payload length the header announced, once a full header was
    // available (0 before that). Lets callers report an oversized length.
    std::uint32_t announcedPayloadLength = 0;
};

// Streaming, partial-read-safe parser for the length-prefixed protocol.
//
// Stateless between calls: each call re-peeks the header from the front of
// the buffer, so a frame split across any number of reads (and across the
// ring buffer's wrap-around) needs no extra bookkeeping here. Bytes are
// consumed only once a whole frame is present.
class FrameParser {
public:
    explicit FrameParser(std::size_t maxPayloadSize = protocol::kDefaultMaxPayloadSize);

    // Extracts at most one message. Call repeatedly until it stops
    // returning Complete to drain every whole frame from the buffer.
    ParseResult parse(RingBuffer& input, protocol::Message& out) const;

    std::size_t maxPayloadSize() const { return maxPayloadSize_; }
    std::size_t maxFrameSize() const { return protocol::kHeaderSize + maxPayloadSize_; }

private:
    std::size_t maxPayloadSize_;
};

} // namespace asyncnet
