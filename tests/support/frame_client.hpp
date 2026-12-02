#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "asyncnet/protocol.hpp"
#include "asyncnet/server.hpp"

namespace asyncnet::test {

// Blocking loopback TCP connect; -1 on failure.
inline int connectLoopback(std::uint16_t port) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

inline bool writeAll(int fd, std::string_view bytes) {
    std::size_t total = 0;
    while (total < bytes.size()) {
        const ssize_t n = write(fd, bytes.data() + total, bytes.size() - total);
        if (n <= 0) return false;
        total += static_cast<std::size_t>(n);
    }
    return true;
}

inline bool readAll(int fd, char* dest, std::size_t len) {
    std::size_t total = 0;
    while (total < len) {
        const ssize_t n = read(fd, dest + total, len - total);
        if (n <= 0) return false;
        total += static_cast<std::size_t>(n);
    }
    return true;
}

// Blocking read of exactly one frame; nullopt on EOF/error. For client
// threads running alongside a server driven by another thread.
inline std::optional<protocol::Message> readFrameBlocking(int fd) {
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

// Single-threaded test client: the test thread both drives the Server and
// talks to it, so every wait pumps bounded server cycles instead of
// blocking on the socket -- a missing response fails the test after
// `timeout` rather than hanging it.
class FrameClient {
public:
    explicit FrameClient(std::uint16_t port) : fd_(connectLoopback(port)) {}
    ~FrameClient() { closeNow(); }

    FrameClient(const FrameClient&) = delete;
    FrameClient& operator=(const FrameClient&) = delete;

    bool connected() const { return fd_ >= 0; }
    int fd() const { return fd_; }

    void closeNow() {
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
    }

    bool sendRaw(std::string_view bytes) { return writeAll(fd_, bytes); }

    bool sendFrame(protocol::MessageType type, std::string_view payload) {
        return sendRaw(protocol::encodeFrame(protocol::wire(type), payload));
    }

    // Next frame from the server, pumping it as needed; nullopt on EOF,
    // error, or timeout.
    std::optional<protocol::Message> receive(
        Server& server, std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            if (auto message = takeBufferedFrame()) return message;
            if (eof_) return std::nullopt;
            if (!pumpOnce(server, deadline)) return std::nullopt;
        }
    }

    // True once the server has closed the connection (clean EOF or reset).
    bool waitForClose(Server& server,
                      std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!eof_) {
            if (!pumpOnce(server, deadline)) return false;
        }
        return true;
    }

    // True if no bytes at all arrive while pumping the server for `window`.
    bool staysSilentFor(Server& server, std::chrono::milliseconds window) {
        const auto deadline = std::chrono::steady_clock::now() + window;
        while (std::chrono::steady_clock::now() < deadline) {
            server.runOnce(5);
            readAvailable();
            if (!buffered_.empty() || eof_) return false;
        }
        return true;
    }

private:
    std::optional<protocol::Message> takeBufferedFrame() {
        if (buffered_.size() < protocol::kHeaderSize) return std::nullopt;
        const protocol::FrameHeader header = protocol::decodeHeader(buffered_.data());
        const std::size_t frameSize = protocol::kHeaderSize + header.payloadLength;
        if (buffered_.size() < frameSize) return std::nullopt;
        protocol::Message message{header.type,
                                  buffered_.substr(protocol::kHeaderSize, header.payloadLength)};
        buffered_.erase(0, frameSize);
        return message;
    }

    // Drains whatever the socket has right now without blocking.
    void readAvailable() {
        char chunk[4096];
        for (;;) {
            const ssize_t n = recv(fd_, chunk, sizeof(chunk), MSG_DONTWAIT);
            if (n > 0) {
                buffered_.append(chunk, static_cast<std::size_t>(n));
                continue;
            }
            if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
                eof_ = true; // orderly close, or reset (e.g. ECONNRESET)
            }
            return;
        }
    }

    // One step of "wait for data": read what's there, else give the server
    // a short bounded cycle. False once the deadline has passed.
    bool pumpOnce(Server& server, std::chrono::steady_clock::time_point deadline) {
        const std::size_t before = buffered_.size();
        readAvailable();
        if (buffered_.size() != before || eof_) return true;
        if (std::chrono::steady_clock::now() >= deadline) return false;
        server.runOnce(5);
        return true;
    }

    int fd_;
    std::string buffered_;
    bool eof_ = false;
};

} // namespace asyncnet::test
