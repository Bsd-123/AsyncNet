// asyncnet_client: a small blocking demo client for the M2 protocol, so the
// MVP can be exercised without hand-crafting binary frames. Not a load
// generator -- that's built at M3.

#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

#include "asyncnet/protocol.hpp"

namespace {

namespace protocol = asyncnet::protocol;
using protocol::MessageType;

void printUsage(const char* program) {
    std::fprintf(stderr,
                 "usage: %s [--host HOST] [--port PORT] <command>\n"
                 "commands:\n"
                 "  echo <text>       send ECHO, print the echoed payload\n"
                 "  ping [payload]    send PING, print PONG and the round-trip time\n"
                 "  stats             send STATS, print the server's metrics snapshot\n"
                 "defaults: --host 127.0.0.1 --port 9000\n",
                 program);
}

int connectTo(const std::string& host, const std::string& port) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* results = nullptr;
    const int rc = getaddrinfo(host.c_str(), port.c_str(), &hints, &results);
    if (rc != 0) {
        std::fprintf(stderr, "cannot resolve %s:%s: %s\n", host.c_str(), port.c_str(),
                     gai_strerror(rc));
        return -1;
    }

    int fd = -1;
    for (addrinfo* ai = results; ai != nullptr; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(results);

    if (fd < 0) {
        std::fprintf(stderr, "cannot connect to %s:%s: %s\n", host.c_str(), port.c_str(),
                     std::strerror(errno));
    }
    return fd;
}

bool writeAll(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const ssize_t n = write(fd, bytes.data(), bytes.size());
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        bytes.remove_prefix(static_cast<std::size_t>(n));
    }
    return true;
}

bool readAll(int fd, char* dest, std::size_t len) {
    while (len > 0) {
        const ssize_t n = read(fd, dest, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        dest += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

std::optional<protocol::Message> readFrame(int fd) {
    protocol::EncodedHeader raw{};
    if (!readAll(fd, raw.data(), raw.size())) return std::nullopt;
    const protocol::FrameHeader header = protocol::decodeHeader(raw.data());
    protocol::Message message;
    message.type = header.type;
    message.payload.resize(header.payloadLength);
    if (header.payloadLength > 0 &&
        !readAll(fd, message.payload.data(), message.payload.size())) {
        return std::nullopt;
    }
    return message;
}

// Sends one request and reads its response; prints and fails on ERROR.
std::optional<protocol::Message> roundTrip(int fd, MessageType type, std::string_view payload) {
    if (!writeAll(fd, protocol::encodeFrame(protocol::wire(type), payload))) {
        std::fprintf(stderr, "send failed: %s\n", std::strerror(errno));
        return std::nullopt;
    }
    auto reply = readFrame(fd);
    if (!reply) {
        std::fprintf(stderr, "connection closed before a reply arrived\n");
        return std::nullopt;
    }
    if (reply->type == protocol::wire(MessageType::Error)) {
        std::fprintf(stderr, "server error: %s\n", reply->payload.c_str());
        return std::nullopt;
    }
    return reply;
}

} // namespace

int main(int argc, char** argv) {
    std::string host = "127.0.0.1";
    std::string port = "9000";

    int i = 1;
    for (; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if ((arg == "--host" || arg == "--port") && i + 1 < argc) {
            (arg == "--host" ? host : port) = argv[++i];
        } else if (arg == "-h" || arg == "--help") {
            printUsage(argv[0]);
            return 0;
        } else {
            break; // first non-option is the command
        }
    }
    if (i >= argc) {
        printUsage(argv[0]);
        return 2;
    }

    const std::string_view command = argv[i];
    const std::string argument = (i + 1 < argc) ? argv[i + 1] : "";
    if (command == "echo" && i + 1 >= argc) {
        printUsage(argv[0]);
        return 2;
    }
    if (command != "echo" && command != "ping" && command != "stats") {
        printUsage(argv[0]);
        return 2;
    }

    const int fd = connectTo(host, port);
    if (fd < 0) return 1;

    int status = 1;
    if (command == "echo") {
        if (const auto reply = roundTrip(fd, MessageType::Echo, argument)) {
            std::printf("%s\n", reply->payload.c_str());
            status = 0;
        }
    } else if (command == "ping") {
        const auto start = std::chrono::steady_clock::now();
        if (const auto reply = roundTrip(fd, MessageType::Ping, argument)) {
            const auto rtt = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start);
            const std::string shown = reply->payload.empty() ? "" : " " + reply->payload;
            std::printf("PONG%s rtt=%lldus\n", shown.c_str(),
                        static_cast<long long>(rtt.count()));
            status = 0;
        }
    } else {
        if (const auto reply = roundTrip(fd, MessageType::Stats, "")) {
            std::fwrite(reply->payload.data(), 1, reply->payload.size(), stdout);
            status = 0;
        }
    }

    close(fd);
    return status;
}
