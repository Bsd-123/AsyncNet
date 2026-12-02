#include "asyncnet/application_handler.hpp"

#include <string>

namespace asyncnet {

protocol::Message ApplicationHandler::handle(const protocol::Message& request) const {
    using protocol::MessageType;
    using protocol::wire;

    switch (static_cast<MessageType>(request.type)) {
        case MessageType::Echo:
            return {wire(MessageType::Echo), request.payload};
        case MessageType::Ping:
            return {wire(MessageType::Pong), request.payload};
        case MessageType::Stats:
            // Counters as of right now: the STATS request itself has already
            // been recorded inbound, its reply not yet outbound.
            return {wire(MessageType::StatsReply), formatSnapshot(inspector_.snapshot())};
        case MessageType::Pong:
        case MessageType::StatsReply:
        case MessageType::Error:
            return {wire(MessageType::Error),
                    std::string("message type ") + protocol::messageTypeName(request.type) +
                        " (" + std::to_string(request.type) +
                        ") is server-to-client only"};
    }
    return {wire(MessageType::Error),
            "unknown message type " + std::to_string(request.type)};
}

} // namespace asyncnet
