#pragma once

#include "asyncnet/message_inspector.hpp"
#include "asyncnet/protocol.hpp"

namespace asyncnet {

// The application layer: maps one request message to one response message
// (M2 plan, "Wire Format"). Pure request -> response logic with no I/O, so
// it's testable without sockets.
//
//   ECHO  -> ECHO        (same payload)
//   PING  -> PONG        (same payload, so clients can match replies)
//   STATS -> STATS_REPLY (MessageInspector snapshot as key=value lines)
//   anything else -> ERROR (the frame was well-formed; the connection stays open)
class ApplicationHandler {
public:
    explicit ApplicationHandler(const MessageInspector& inspector) : inspector_(inspector) {}

    protocol::Message handle(const protocol::Message& request) const;

private:
    const MessageInspector& inspector_;
};

} // namespace asyncnet
