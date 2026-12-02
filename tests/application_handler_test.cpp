#include "asyncnet/application_handler.hpp"

#include <string>

#include <gtest/gtest.h>

using asyncnet::ApplicationHandler;
using asyncnet::MessageInspector;
using asyncnet::protocol::Message;
using asyncnet::protocol::MessageType;
using asyncnet::protocol::wire;

TEST(ApplicationHandler, EchoReturnsTheSamePayloadAsEcho) {
    MessageInspector inspector;
    ApplicationHandler app(inspector);

    const std::string binary("\x00\x01\xff payload", 11);
    const Message response = app.handle({wire(MessageType::Echo), binary});

    EXPECT_EQ(response.type, wire(MessageType::Echo));
    EXPECT_EQ(response.payload, binary);
}

TEST(ApplicationHandler, PingReturnsPongCarryingThePingPayload) {
    MessageInspector inspector;
    ApplicationHandler app(inspector);

    const Message response = app.handle({wire(MessageType::Ping), "seq=17"});

    EXPECT_EQ(response.type, wire(MessageType::Pong));
    EXPECT_EQ(response.payload, "seq=17");
}

TEST(ApplicationHandler, StatsReturnsCurrentInspectorSnapshot) {
    MessageInspector inspector;
    ApplicationHandler app(inspector);
    inspector.recordInbound(1, {wire(MessageType::Echo), "abc"});
    inspector.recordInbound(1, {wire(MessageType::Stats), ""});

    const Message response = app.handle({wire(MessageType::Stats), ""});

    EXPECT_EQ(response.type, wire(MessageType::StatsReply));
    EXPECT_NE(response.payload.find("messages_in=2\n"), std::string::npos) << response.payload;
    EXPECT_NE(response.payload.find("in.STATS.messages=1\n"), std::string::npos)
        << response.payload;
}

TEST(ApplicationHandler, UnknownTypeGetsErrorNamingTheType) {
    MessageInspector inspector;
    ApplicationHandler app(inspector);

    const Message response = app.handle({42, "whatever"});

    EXPECT_EQ(response.type, wire(MessageType::Error));
    EXPECT_NE(response.payload.find("42"), std::string::npos) << response.payload;
}

TEST(ApplicationHandler, ServerOnlyTypesFromClientsGetError) {
    MessageInspector inspector;
    ApplicationHandler app(inspector);

    for (const MessageType type : {MessageType::Pong, MessageType::StatsReply, MessageType::Error}) {
        const Message response = app.handle({wire(type), ""});
        EXPECT_EQ(response.type, wire(MessageType::Error)) << "type=" << wire(type);
        EXPECT_NE(response.payload.find("server-to-client"), std::string::npos)
            << response.payload;
    }
}
