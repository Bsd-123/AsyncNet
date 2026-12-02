#pragma once

#include <string>

#include "asyncnet/connection.hpp"
#include "asyncnet/ring_buffer.hpp"

namespace asyncnet::test {

// M1's application logic as a Connection::InputHandler: every byte read is
// echoed back unparsed. Lets the transport-level tests (partial reads,
// backpressure, overflow, teardown) keep exercising Connection directly,
// independent of the M2 protocol layer.
inline void rawEcho(Connection& connection, RingBuffer& input) {
    std::string bytes(input.size(), '\0');
    input.peek(bytes.data(), bytes.size());
    input.consume(bytes.size());
    connection.send({bytes}); // overflow closes the connection (close-on-full)
}

} // namespace asyncnet::test
