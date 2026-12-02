#include <chrono>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <string>
#include <string_view>

#include "asyncnet/logger.hpp"
#include "asyncnet/server.hpp"

namespace {

using namespace std::chrono_literals;

constexpr std::uint16_t kDefaultPort = 9000;

void printUsage(const char* program) {
    std::fprintf(stderr,
                 "usage: %s [port] [--log-messages]\n"
                 "  port            TCP port to listen on (default %u)\n"
                 "  --log-messages  log one line per message in each direction\n",
                 program, static_cast<unsigned>(kDefaultPort));
}

bool parsePort(std::string_view text, std::uint16_t& out) {
    if (text.empty() || text.size() > 5) return false;
    unsigned value = 0;
    for (const char c : text) {
        if (c < '0' || c > '9') return false;
        value = value * 10 + static_cast<unsigned>(c - '0');
    }
    if (value > 65535) return false;
    out = static_cast<std::uint16_t>(value);
    return true;
}

} // namespace

// The M2 MVP server: length-prefixed binary protocol (ECHO, PING/PONG,
// STATS) on the single-threaded M1 engine, with MessageInspector metrics
// logged periodically and summarized on SIGINT/SIGTERM shutdown.
int main(int argc, char** argv) {
    asyncnet::ServerConfig config;
    config.port = kDefaultPort;
    config.idleTimeout = 60s;
    config.metricsInterval = 10s;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--log-messages") {
            config.logMessages = true;
        } else if (arg == "-h" || arg == "--help") {
            printUsage(argv[0]);
            return 0;
        } else if (!parsePort(arg, config.port)) {
            printUsage(argv[0]);
            return 2;
        }
    }

    try {
        asyncnet::Server server(config);
        ASYNCNET_LOG_INFO("AsyncNet server listening on port " +
                           std::to_string(server.boundPort()));
        server.run();
    } catch (const std::exception& e) {
        ASYNCNET_LOG_ERROR(std::string("fatal: ") + e.what());
        return 1;
    }
    return 0;
}
