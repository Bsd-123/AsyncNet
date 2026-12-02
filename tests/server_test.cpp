#include "asyncnet/server.hpp"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "support/frame_client.hpp"

using asyncnet::Server;
using asyncnet::ServerConfig;
using asyncnet::protocol::Message;
using asyncnet::protocol::MessageType;
using asyncnet::protocol::encodeFrame;
using asyncnet::protocol::kHeaderSize;
using asyncnet::protocol::wire;
using asyncnet::test::FrameClient;
using namespace std::chrono_literals;

namespace {

ServerConfig testConfig() {
    ServerConfig config;
    config.port = 0; // ephemeral: tests never collide on a fixed port
    return config;
}

std::size_t countOf(const std::string& haystack, const std::string& needle) {
    std::size_t count = 0;
    for (std::size_t pos = haystack.find(needle); pos != std::string::npos;
         pos = haystack.find(needle, pos + 1)) {
        ++count;
    }
    return count;
}

} // namespace

// --- Message types, end to end over real loopback TCP ---------------------

TEST(Server, EchoRoundTripsPayloadUnchanged) {
    Server server(testConfig());
    FrameClient client(server.boundPort());
    ASSERT_TRUE(client.connected());

    const std::string binary("\x00\x01\xfe\xff tail", 9);
    ASSERT_TRUE(client.sendFrame(MessageType::Echo, binary));

    const auto reply = client.receive(server);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->type, wire(MessageType::Echo));
    EXPECT_EQ(reply->payload, binary);
}

TEST(Server, PingGetsPongCarryingThePingPayload) {
    Server server(testConfig());
    FrameClient client(server.boundPort());
    ASSERT_TRUE(client.sendFrame(MessageType::Ping, "seq=1"));

    const auto reply = client.receive(server);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->type, wire(MessageType::Pong));
    EXPECT_EQ(reply->payload, "seq=1");
}

TEST(Server, StatsReflectsTrafficSoFar) {
    Server server(testConfig());
    FrameClient client(server.boundPort());

    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(client.sendFrame(MessageType::Echo, "abc"));
        ASSERT_TRUE(client.receive(server).has_value());
    }
    ASSERT_TRUE(client.sendFrame(MessageType::Stats, ""));

    const auto reply = client.receive(server);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->type, wire(MessageType::StatsReply));
    EXPECT_NE(reply->payload.find("messages_in=3\n"), std::string::npos) << reply->payload;
    EXPECT_NE(reply->payload.find("in.ECHO.messages=2\n"), std::string::npos) << reply->payload;
    EXPECT_NE(reply->payload.find("out.ECHO.messages=2\n"), std::string::npos) << reply->payload;
    EXPECT_NE(reply->payload.find("latency_samples=2\n"), std::string::npos) << reply->payload;
}

TEST(Server, UnknownTypeGetsErrorAndConnectionStaysOpen) {
    Server server(testConfig());
    FrameClient client(server.boundPort());

    ASSERT_TRUE(client.sendRaw(encodeFrame(42, "??")));
    const auto error = client.receive(server);
    ASSERT_TRUE(error.has_value());
    EXPECT_EQ(error->type, wire(MessageType::Error));
    EXPECT_NE(error->payload.find("42"), std::string::npos) << error->payload;

    // A well-formed frame of an unknown type isn't a stream error: the same
    // connection keeps working.
    ASSERT_TRUE(client.sendFrame(MessageType::Echo, "still here"));
    const auto echo = client.receive(server);
    ASSERT_TRUE(echo.has_value());
    EXPECT_EQ(echo->payload, "still here");
}

// --- Correctness matrix: framing under arbitrary TCP segmentation ---------

TEST(Server, PartialHeaderAcrossSeparateWritesIsReassembled) {
    Server server(testConfig());
    FrameClient client(server.boundPort());
    const std::string frame = encodeFrame(wire(MessageType::Echo), "split header");

    ASSERT_TRUE(client.sendRaw(frame.substr(0, 3))); // half the header
    // The server must wait for the rest, not answer or choke on a fragment.
    EXPECT_TRUE(client.staysSilentFor(server, 50ms));

    ASSERT_TRUE(client.sendRaw(frame.substr(3)));
    const auto reply = client.receive(server);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->payload, "split header");
}

TEST(Server, PartialPayloadAcrossSeparateWritesIsReassembled) {
    Server server(testConfig());
    FrameClient client(server.boundPort());
    const std::string payload(1000, 'p');
    const std::string frame = encodeFrame(wire(MessageType::Echo), payload);

    ASSERT_TRUE(client.sendRaw(frame.substr(0, kHeaderSize + 400)));
    EXPECT_TRUE(client.staysSilentFor(server, 50ms));

    ASSERT_TRUE(client.sendRaw(frame.substr(kHeaderSize + 400)));
    const auto reply = client.receive(server);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->payload, payload);
}

TEST(Server, MultipleMessagesInOneWriteAreAllAnsweredInOrder) {
    Server server(testConfig());
    FrameClient client(server.boundPort());

    // Five frames coalesced into a single write -- one read on the server.
    const std::string batch =
        encodeFrame(wire(MessageType::Echo), "one") + encodeFrame(wire(MessageType::Ping), "two") +
        encodeFrame(wire(MessageType::Echo), "") + encodeFrame(77, "four") +
        encodeFrame(wire(MessageType::Echo), "five");
    ASSERT_TRUE(client.sendRaw(batch));

    const std::vector<std::pair<MessageType, std::string>> expected = {
        {MessageType::Echo, "one"}, {MessageType::Pong, "two"}, {MessageType::Echo, ""},
        {MessageType::Error, ""},   {MessageType::Echo, "five"},
    };
    for (std::size_t i = 0; i < expected.size(); ++i) {
        const auto reply = client.receive(server);
        ASSERT_TRUE(reply.has_value()) << "reply " << i;
        EXPECT_EQ(reply->type, wire(expected[i].first)) << "reply " << i;
        if (expected[i].first != MessageType::Error) {
            EXPECT_EQ(reply->payload, expected[i].second) << "reply " << i;
        }
    }
}

TEST(Server, OversizedFrameGetsErrorThenCloseWithoutAffectingOthers) {
    ServerConfig config = testConfig();
    config.maxPayloadSize = 16;
    Server server(config);

    FrameClient bystander(server.boundPort());
    FrameClient offender(server.boundPort());

    // Only the header is sent: rejection must not wait for 1000 payload bytes.
    ASSERT_TRUE(offender.sendRaw(encodeFrame(wire(MessageType::Echo), std::string(1000, 'x'))
                                     .substr(0, kHeaderSize)));

    const auto error = offender.receive(server);
    ASSERT_TRUE(error.has_value());
    EXPECT_EQ(error->type, wire(MessageType::Error));
    EXPECT_NE(error->payload.find("1000"), std::string::npos) << error->payload;
    EXPECT_TRUE(offender.waitForClose(server));
    EXPECT_EQ(server.inspector().snapshot().protocolErrors, 1u);

    ASSERT_TRUE(bystander.sendFrame(MessageType::Echo, "fine"));
    const auto echo = bystander.receive(server);
    ASSERT_TRUE(echo.has_value());
    EXPECT_EQ(echo->payload, "fine");
}

TEST(Server, ClientDisconnectMidMessageIsCleanedUp) {
    Server server(testConfig());
    FrameClient leaver(server.boundPort());
    FrameClient stayer(server.boundPort());

    // Prove both are accepted and live before one of them leaves.
    ASSERT_TRUE(stayer.sendFrame(MessageType::Ping, ""));
    ASSERT_TRUE(stayer.receive(server).has_value());
    ASSERT_TRUE(leaver.sendFrame(MessageType::Ping, ""));
    ASSERT_TRUE(leaver.receive(server).has_value());
    ASSERT_EQ(server.connectionCount(), 2u);

    // Header promises 100 bytes; only 10 arrive before the client vanishes.
    const std::string frame = encodeFrame(wire(MessageType::Echo), std::string(100, 'd'));
    ASSERT_TRUE(leaver.sendRaw(frame.substr(0, kHeaderSize + 10)));
    leaver.closeNow();

    for (int i = 0; i < 100 && server.connectionCount() != 1; ++i) {
        server.runOnce(5);
    }
    EXPECT_EQ(server.connectionCount(), 1u);

    ASSERT_TRUE(stayer.sendFrame(MessageType::Echo, "unaffected"));
    const auto echo = stayer.receive(server);
    ASSERT_TRUE(echo.has_value());
    EXPECT_EQ(echo->payload, "unaffected");
}

// --- Configuration and metrics --------------------------------------------

TEST(Server, RejectsConfigWhereMaxFrameCannotFitInConnectionBuffer) {
    ServerConfig config = testConfig();
    config.connectionBufferCapacity = 1024;
    config.maxPayloadSize = 1024; // + 6-byte header > 1024
    EXPECT_THROW(Server server(config), std::invalid_argument);

    config.maxPayloadSize = 1024 - kHeaderSize; // exactly fits
    EXPECT_NO_THROW(Server server(config));
}

TEST(Server, MetricsIntervalBoundsAnOtherwiseIndefiniteWait) {
    ServerConfig config = testConfig();
    config.metricsInterval = 30ms; // no idle timeout, no clients: nothing else to wake it
    Server server(config);

    const auto start = std::chrono::steady_clock::now();
    server.runOnce(); // would block forever without the report deadline
    const auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_GE(elapsed, 25ms);
    EXPECT_LT(elapsed, 1s);
}

TEST(Server, LatencyIsRecordedForEveryAnsweredMessage) {
    Server server(testConfig());
    FrameClient client(server.boundPort());

    ASSERT_TRUE(client.sendRaw(encodeFrame(wire(MessageType::Echo), "a") +
                               encodeFrame(wire(MessageType::Ping), "b")));
    ASSERT_TRUE(client.receive(server).has_value());
    ASSERT_TRUE(client.receive(server).has_value());

    const auto snapshot = server.inspector().snapshot();
    EXPECT_EQ(snapshot.latencySamples, 2u);
    EXPECT_LE(snapshot.latencyP50, snapshot.latencyMax);
}

// --- M1 guarantees, still holding with the protocol on top ----------------

TEST(Server, IdleConnectionIsClosedAfterTimeout) {
    ServerConfig config = testConfig();
    config.idleTimeout = 80ms;
    Server server(config);
    FrameClient client(server.boundPort());

    // Sends nothing at all. Bounded by 1s, well past the 80ms timeout.
    EXPECT_TRUE(client.waitForClose(server, 1s));
}

TEST(Server, ActivityKeepsConnectionPastIdleTimeout) {
    ServerConfig config = testConfig();
    config.idleTimeout = 80ms;
    Server server(config);
    FrameClient client(server.boundPort());

    // Stay active across ~3x the timeout window.
    for (int i = 0; i < 6; ++i) {
        std::this_thread::sleep_for(40ms);
        ASSERT_TRUE(client.sendFrame(MessageType::Ping, std::to_string(i)));
        const auto reply = client.receive(server);
        ASSERT_TRUE(reply.has_value()) << "closed despite activity at round " << i;
        EXPECT_EQ(reply->payload, std::to_string(i));
    }
}

TEST(Server, ShutdownStopsAcceptingNewConnectionsImmediately) {
    ServerConfig config = testConfig();
    config.shutdownGracePeriod = 50ms;
    Server server(config);
    const std::uint16_t port = server.boundPort();

    server.requestShutdown(); // closes the listen socket synchronously

    const int fd = asyncnet::test::connectLoopback(port);
    EXPECT_LT(fd, 0); // nothing listening anymore: connection refused
    if (fd >= 0) close(fd);
    EXPECT_EQ(server.boundPort(), port); // still answerable after the acceptor is gone
}

TEST(Server, GracefulShutdownFlushesPendingResponseBeforeClosing) {
    ServerConfig config = testConfig();
    config.shutdownGracePeriod = 200ms;
    Server server(config);
    FrameClient client(server.boundPort());
    for (int i = 0; i < 20 && server.connectionCount() == 0; ++i) server.runOnce(5); // accept

    ASSERT_TRUE(client.sendFrame(MessageType::Echo, "bye"));
    // One cycle: read + response enqueued. Writable interest only takes
    // effect on the next poll, so the response is still unflushed here.
    server.runOnce(200);

    server.requestShutdown();
    for (int i = 0; i < 50 && !server.loop().stopRequested(); ++i) {
        server.runOnce();
    }
    EXPECT_TRUE(server.loop().stopRequested());

    // The response queued before shutdown still went out, then the close.
    const auto reply = asyncnet::test::readFrameBlocking(client.fd());
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->payload, "bye");
    char byte;
    EXPECT_EQ(read(client.fd(), &byte, 1), 0);
}

TEST(Server, GracefulShutdownForceClosesStragglersWithinBoundedWindow) {
    ServerConfig config = testConfig();
    config.shutdownGracePeriod = 60ms;
    Server server(config);

    // Connected but silent: nothing would ever make it close on its own.
    FrameClient client(server.boundPort());
    for (int i = 0; i < 20 && server.connectionCount() == 0; ++i) server.runOnce(5);
    ASSERT_EQ(server.connectionCount(), 1u);

    server.requestShutdown();
    for (int i = 0; i < 50 && !server.loop().stopRequested(); ++i) {
        server.runOnce();
    }
    EXPECT_TRUE(server.loop().stopRequested());

    char byte;
    EXPECT_EQ(recv(client.fd(), &byte, 1, 0), 0); // force-closed, not hung
}

TEST(Server, SigintTriggersGracefulShutdown) {
    ServerConfig config = testConfig();
    config.shutdownGracePeriod = 60ms;
    Server server(config);

    raise(SIGINT); // handler writes to the shutdown eventfd synchronously

    for (int i = 0; i < 50 && !server.loop().stopRequested(); ++i) {
        server.runOnce();
    }
    EXPECT_TRUE(server.loop().stopRequested());
}

// --- Concurrency (correctness, not performance -- that's M3) --------------

// 100+ real loopback clients against the single-threaded server at once.
// Each pipelines several framed messages in one write, then checks every
// response arrives intact and in order on its own connection.
TEST(Server, HandlesOneHundredConcurrentClientsCorrectly) {
    // Bounded per-cycle waits keep a genuine bug from hanging the test.
    Server server(testConfig());
    const std::uint16_t port = server.boundPort();

    constexpr int kNumClients = 120;
    constexpr int kMessagesPerClient = 5;

    std::vector<std::thread> clients;
    std::vector<char> ok(kNumClients, 0); // each thread writes only its own slot
    std::atomic<int> doneCount{0};

    clients.reserve(kNumClients);
    for (int i = 0; i < kNumClients; ++i) {
        clients.emplace_back([i, port, &ok, &doneCount]() {
            struct DoneGuard {
                std::atomic<int>& counter;
                ~DoneGuard() { ++counter; }
            } doneGuard{doneCount};

            const int fd = asyncnet::test::connectLoopback(port);
            if (fd < 0) return;

            std::vector<std::string> payloads;
            std::string batch;
            for (int k = 0; k < kMessagesPerClient; ++k) {
                // Distinct per client and message, and of varying length.
                std::string payload = "c" + std::to_string(i) + "m" + std::to_string(k) + ":";
                payload.append(static_cast<std::size_t>(17 * k + i % 13), static_cast<char>('a' + k));
                batch += encodeFrame(wire(MessageType::Echo), payload);
                payloads.push_back(std::move(payload));
            }
            batch += encodeFrame(wire(MessageType::Ping), "done");

            bool good = asyncnet::test::writeAll(fd, batch);
            for (int k = 0; good && k < kMessagesPerClient; ++k) {
                const auto reply = asyncnet::test::readFrameBlocking(fd);
                good = reply && reply->type == wire(MessageType::Echo) &&
                       reply->payload == payloads[static_cast<std::size_t>(k)];
            }
            if (good) {
                const auto pong = asyncnet::test::readFrameBlocking(fd);
                good = pong && pong->type == wire(MessageType::Pong) && pong->payload == "done";
            }

            close(fd);
            ok[static_cast<std::size_t>(i)] = good ? 1 : 0;
        });
    }

    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (doneCount.load() < kNumClients && std::chrono::steady_clock::now() < deadline) {
        server.runOnce(10);
    }
    for (auto& t : clients) t.join();

    ASSERT_EQ(doneCount.load(), kNumClients) << "test timed out before all clients finished";
    for (int i = 0; i < kNumClients; ++i) {
        EXPECT_EQ(ok[static_cast<std::size_t>(i)], 1) << "client " << i << " got a wrong response";
    }

    const auto snapshot = server.inspector().snapshot();
    EXPECT_EQ(snapshot.messagesIn,
              static_cast<std::uint64_t>(kNumClients * (kMessagesPerClient + 1)));
    EXPECT_EQ(snapshot.messagesOut, snapshot.messagesIn);
    EXPECT_EQ(countOf(asyncnet::formatSnapshot(snapshot), "in.PING.messages="), 1u);
}
