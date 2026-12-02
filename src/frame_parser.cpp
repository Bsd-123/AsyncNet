#include "asyncnet/frame_parser.hpp"

namespace asyncnet {

FrameParser::FrameParser(std::size_t maxPayloadSize) : maxPayloadSize_(maxPayloadSize) {}

ParseResult FrameParser::parse(RingBuffer& input, protocol::Message& out) const {
    using protocol::kHeaderSize;

    if (input.size() < kHeaderSize) {
        return {ParseStatus::NeedMoreData, 0}; // partial header
    }

    protocol::EncodedHeader rawHeader{};
    input.peek(rawHeader.data(), kHeaderSize);
    const protocol::FrameHeader header = protocol::decodeHeader(rawHeader.data());

    // Rejected from the header alone: waiting for the payload first could
    // mean waiting forever for bytes that would never fit in the buffer.
    if (header.payloadLength > maxPayloadSize_) {
        return {ParseStatus::PayloadTooLarge, header.payloadLength};
    }

    const std::size_t frameSize = kHeaderSize + header.payloadLength;
    if (input.size() < frameSize) {
        return {ParseStatus::NeedMoreData, header.payloadLength}; // partial payload
    }

    input.consume(kHeaderSize);
    out.type = header.type;
    out.payload.resize(header.payloadLength);
    if (header.payloadLength > 0) {
        input.peek(out.payload.data(), header.payloadLength);
        input.consume(header.payloadLength);
    }
    return {ParseStatus::Complete, header.payloadLength};
}

} // namespace asyncnet
