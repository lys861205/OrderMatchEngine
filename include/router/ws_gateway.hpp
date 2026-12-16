#pragma once

#include "router/json_codec.hpp"
#include "router/router_sequencer.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace orderbook::router {

namespace ws_detail {

inline std::array<std::uint8_t, 20> sha1(std::string_view input) noexcept {
    std::vector<std::uint8_t> data(input.begin(), input.end());
    const std::uint64_t bitLen = static_cast<std::uint64_t>(data.size()) * 8ULL;

    data.push_back(0x80);
    while ((data.size() % 64) != 56) {
        data.push_back(0x00);
    }
    for (int i = 7; i >= 0; --i) {
        data.push_back(static_cast<std::uint8_t>((bitLen >> (i * 8)) & 0xFFU));
    }

    auto rol = [](std::uint32_t v, int bits) noexcept -> std::uint32_t {
        return (v << bits) | (v >> (32 - bits));
    };

    std::uint32_t h0 = 0x67452301U;
    std::uint32_t h1 = 0xEFCDAB89U;
    std::uint32_t h2 = 0x98BADCFEU;
    std::uint32_t h3 = 0x10325476U;
    std::uint32_t h4 = 0xC3D2E1F0U;

    for (std::size_t chunk = 0; chunk < data.size(); chunk += 64) {
        std::uint32_t w[80]{};
        for (int i = 0; i < 16; ++i) {
            const std::size_t j = chunk + static_cast<std::size_t>(i) * 4;
            w[i] = (static_cast<std::uint32_t>(data[j]) << 24) |
                   (static_cast<std::uint32_t>(data[j + 1]) << 16) |
                   (static_cast<std::uint32_t>(data[j + 2]) << 8) |
                   static_cast<std::uint32_t>(data[j + 3]);
        }
        for (int i = 16; i < 80; ++i) {
            w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        }

        std::uint32_t a = h0, b = h1, c = h2, d = h3, e = h4;
        for (int i = 0; i < 80; ++i) {
            std::uint32_t f = 0, k = 0;
            if (i < 20) {
                f = (b & c) | ((~b) & d);
                k = 0x5A827999U;
            } else if (i < 40) {
                f = b ^ c ^ d;
                k = 0x6ED9EBA1U;
            } else if (i < 60) {
                f = (b & c) | (b & d) | (c & d);
                k = 0x8F1BBCDCU;
            } else {
                f = b ^ c ^ d;
                k = 0xCA62C1D6U;
            }
            const std::uint32_t temp = rol(a, 5) + f + e + k + w[i];
            e = d;
            d = c;
            c = rol(b, 30);
            b = a;
            a = temp;
        }
        h0 += a;
        h1 += b;
        h2 += c;
        h3 += d;
        h4 += e;
    }

    std::array<std::uint8_t, 20> digest{};
    const std::uint32_t hs[5] = {h0, h1, h2, h3, h4};
    for (int i = 0; i < 5; ++i) {
        digest[i * 4 + 0] = static_cast<std::uint8_t>((hs[i] >> 24) & 0xFFU);
        digest[i * 4 + 1] = static_cast<std::uint8_t>((hs[i] >> 16) & 0xFFU);
        digest[i * 4 + 2] = static_cast<std::uint8_t>((hs[i] >> 8) & 0xFFU);
        digest[i * 4 + 3] = static_cast<std::uint8_t>(hs[i] & 0xFFU);
    }
    return digest;
}

inline std::string base64Encode(const std::uint8_t* data, std::size_t len) {
    static constexpr char kTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((len + 2) / 3) * 4);
    for (std::size_t i = 0; i < len; i += 3) {
        const std::uint32_t b0 = data[i];
        const std::uint32_t b1 = (i + 1 < len) ? data[i + 1] : 0;
        const std::uint32_t b2 = (i + 2 < len) ? data[i + 2] : 0;
        const std::uint32_t triple = (b0 << 16) | (b1 << 8) | b2;
        out.push_back(kTable[(triple >> 18) & 0x3FU]);
        out.push_back(kTable[(triple >> 12) & 0x3FU]);
        out.push_back((i + 1 < len) ? kTable[(triple >> 6) & 0x3FU] : '=');
        out.push_back((i + 2 < len) ? kTable[triple & 0x3FU] : '=');
    }
    return out;
}

inline std::string computeWebSocketAccept(std::string_view clientKey) {
    static constexpr std::string_view kGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    std::string combined;
    combined.reserve(clientKey.size() + kGuid.size());
    combined.append(clientKey);
    combined.append(kGuid);
    const auto digest = sha1(combined);
    return base64Encode(digest.data(), digest.size());
}

inline std::string encodeWsFrame(std::uint8_t opcode, std::string_view payload) {
    std::string frame;
    frame.reserve(payload.size() + 10);
    frame.push_back(static_cast<char>(0x80U | (opcode & 0x0FU))); // FIN=1

    const std::size_t len = payload.size();
    if (len < 126) {
        frame.push_back(static_cast<char>(len));
    } else if (len <= 0xFFFF) {
        frame.push_back(static_cast<char>(126));
        frame.push_back(static_cast<char>((len >> 8) & 0xFFU));
        frame.push_back(static_cast<char>(len & 0xFFU));
    } else {
        frame.push_back(static_cast<char>(127));
        const std::uint64_t len64 = static_cast<std::uint64_t>(len);
        for (int i = 7; i >= 0; --i) {
            frame.push_back(static_cast<char>((len64 >> (i * 8)) & 0xFFU));
        }
    }
    frame.append(payload);
    return frame;
}

inline bool setNonBlocking(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

inline std::string extractHeaderCaseInsensitive(std::string_view headers, std::string_view target) {
    std::size_t pos = 0;
    while (pos < headers.size()) {
        std::size_t lineEnd = headers.find("\r\n", pos);
        if (lineEnd == std::string_view::npos) lineEnd = headers.size();
        const std::string_view line = headers.substr(pos, lineEnd - pos);
        const std::size_t colon = line.find(':');
        if (colon != std::string_view::npos) {
            const std::string_view name = line.substr(0, colon);
            if (name.size() == target.size() &&
                std::equal(name.begin(), name.end(), target.begin(), [](char a, char b) {
                    return std::tolower(static_cast<unsigned char>(a)) ==
                           std::tolower(static_cast<unsigned char>(b));
                })) {
                std::string_view val = line.substr(colon + 1);
                while (!val.empty() && (val.front() == ' ' || val.front() == '\t')) {
                    val.remove_prefix(1);
                }
                while (!val.empty() && (val.back() == ' ' || val.back() == '\t')) {
                    val.remove_suffix(1);
                }
                return std::string(val);
            }
        }
        pos = lineEnd + 2;
    }
    return {};
}

} // namespace ws_detail

/**
 * @brief Zero-dependency C++20 POSIX WebSocket Gateway.
 *
 * Accepts client WebSocket connections, parses JSON order commands, routes them
 * into RouterSequencer, and pushes execution/trade notifications back to the
 * involved Maker and Taker client WebSocket sessions.
 */
template <typename RouterT = RouterSequencer>
class WsGatewayT {
public:
    explicit WsGatewayT(RouterT& router)
        : router_(router) {}

    ~WsGatewayT() {
        stop();
    }

    WsGatewayT(const WsGatewayT&) = delete;
    WsGatewayT& operator=(const WsGatewayT&) = delete;

    [[nodiscard]] bool start(std::uint16_t port = 8080, const char* bindIp = "127.0.0.1") {
        if (running_.load(std::memory_order_acquire)) return false;

        listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (listenFd_ < 0) return false;

        int opt = 1;
        ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        if (!ws_detail::setNonBlocking(listenFd_)) {
            ::close(listenFd_);
            listenFd_ = -1;
            return false;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (::inet_pton(AF_INET, bindIp, &addr.sin_addr) != 1) {
            ::close(listenFd_);
            listenFd_ = -1;
            return false;
        }

        if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            ::close(listenFd_);
            listenFd_ = -1;
            return false;
        }

        if (::listen(listenFd_, 128) < 0) {
            ::close(listenFd_);
            listenFd_ = -1;
            return false;
        }

        socklen_t len = sizeof(addr);
        if (::getsockname(listenFd_, reinterpret_cast<sockaddr*>(&addr), &len) == 0) {
            boundPort_ = ntohs(addr.sin_port);
        }

        running_.store(true, std::memory_order_release);
        ioThread_ = std::thread([this]() { eventLoop(); });
        return true;
    }

    void stop() {
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }
        if (ioThread_.joinable()) {
            ioThread_.join();
        }
        for (auto& [fd, conn] : clients_) {
            ::close(fd);
        }
        clients_.clear();
        accountToFd_.clear();
        if (listenFd_ >= 0) {
            ::close(listenFd_);
            listenFd_ = -1;
        }
    }

    [[nodiscard]] std::uint16_t port() const noexcept { return boundPort_; }

private:
    struct ClientConn {
        int fd{-1};
        bool upgraded{false};
        AccountId accountId{0};
        std::string recvBuf;
        std::string sendBuf;
    };

    void eventLoop() {
        std::vector<pollfd> pfds;
        while (running_.load(std::memory_order_acquire)) {
            pfds.clear();
            pfds.push_back(pollfd{listenFd_, POLLIN, 0});
            for (const auto& [fd, conn] : clients_) {
                short events = POLLIN;
                if (!conn.sendBuf.empty()) {
                    events |= POLLOUT;
                }
                pfds.push_back(pollfd{fd, events, 0});
            }

            const int ready = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 1);
            if (ready > 0) {
                if ((pfds[0].revents & POLLIN) != 0) {
                    acceptClients();
                }

                std::vector<int> toClose;
                for (std::size_t i = 1; i < pfds.size(); ++i) {
                    const int fd = pfds[i].fd;
                    const short rev = pfds[i].revents;
                    if ((rev & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                        toClose.push_back(fd);
                        continue;
                    }
                    if ((rev & POLLIN) != 0) {
                        if (!handleRead(fd)) {
                            toClose.push_back(fd);
                            continue;
                        }
                    }
                    if ((rev & POLLOUT) != 0) {
                        if (!flushSend(fd)) {
                            toClose.push_back(fd);
                            continue;
                        }
                    }
                }
                for (int fd : toClose) {
                    closeClient(fd);
                }
            }

            // Drain matching events from all shards and push to Maker/Taker WebSockets
            dispatchShardEvents();
        }
    }

    void acceptClients() {
        while (true) {
            sockaddr_in clientAddr{};
            socklen_t len = sizeof(clientAddr);
            const int clientFd = ::accept(listenFd_, reinterpret_cast<sockaddr*>(&clientAddr), &len);
            if (clientFd < 0) {
                break;
            }
            ws_detail::setNonBlocking(clientFd);
            int nodelay = 1;
            ::setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
            clients_.emplace(clientFd, ClientConn{clientFd, false, 0, {}, {}});
        }
    }

    bool handleRead(int fd) {
        auto it = clients_.find(fd);
        if (it == clients_.end()) return false;
        ClientConn& conn = it->second;

        char buf[4096];
        while (true) {
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n > 0) {
                conn.recvBuf.append(buf, static_cast<std::size_t>(n));
            } else if (n == 0) {
                return false;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                return false;
            }
        }

        if (!conn.upgraded) {
            const std::size_t hdrEnd = conn.recvBuf.find("\r\n\r\n");
            if (hdrEnd == std::string::npos) {
                return conn.recvBuf.size() < 16384;
            }
            const std::string_view headers(conn.recvBuf.data(), hdrEnd);
            const std::string key = ws_detail::extractHeaderCaseInsensitive(headers, "Sec-WebSocket-Key");
            if (key.empty()) {
                return false;
            }
            const std::string accept = ws_detail::computeWebSocketAccept(key);
            std::string resp =
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";
            conn.sendBuf.append(resp);
            conn.recvBuf.erase(0, hdrEnd + 4);
            conn.upgraded = true;
            if (!flushSend(fd)) return false;
        }

        return processWsFrames(conn);
    }

    bool processWsFrames(ClientConn& conn) {
        while (conn.recvBuf.size() >= 2) {
            const auto* b = reinterpret_cast<const std::uint8_t*>(conn.recvBuf.data());
            const std::uint8_t opcode = b[0] & 0x0FU;
            const bool masked = (b[1] & 0x80U) != 0;
            std::uint64_t payloadLen = b[1] & 0x7FU;
            std::size_t offset = 2;

            if (payloadLen == 126) {
                if (conn.recvBuf.size() < offset + 2) return true;
                payloadLen = (static_cast<std::uint64_t>(b[2]) << 8) | b[3];
                offset += 2;
            } else if (payloadLen == 127) {
                if (conn.recvBuf.size() < offset + 8) return true;
                payloadLen = 0;
                for (int i = 0; i < 8; ++i) {
                    payloadLen = (payloadLen << 8) | b[offset + static_cast<std::size_t>(i)];
                }
                offset += 8;
            }

            if (masked && conn.recvBuf.size() < offset + 4) return true;
            const std::size_t maskOffset = offset;
            if (masked) offset += 4;

            if (conn.recvBuf.size() < offset + payloadLen) return true;

            std::string payload(conn.recvBuf.data() + offset, static_cast<std::size_t>(payloadLen));
            if (masked) {
                const auto* mask = reinterpret_cast<const std::uint8_t*>(conn.recvBuf.data() + maskOffset);
                for (std::size_t i = 0; i < payload.size(); ++i) {
                    payload[i] = static_cast<char>(static_cast<std::uint8_t>(payload[i]) ^ mask[i & 3U]);
                }
            }
            conn.recvBuf.erase(0, offset + static_cast<std::size_t>(payloadLen));

            if (opcode == 0x8) { // Close
                conn.sendBuf.append(ws_detail::encodeWsFrame(0x8, ""));
                (void)flushSend(conn.fd);
                return false;
            } else if (opcode == 0x9) { // Ping -> Pong
                conn.sendBuf.append(ws_detail::encodeWsFrame(0xA, payload));
                (void)flushSend(conn.fd);
            } else if (opcode == 0x1) { // Text
                handleJsonMessage(conn, payload);
            }
        }
        return true;
    }

    void handleJsonMessage(ClientConn& conn, std::string_view msg) {
        auto cmdOpt = parseClientCommand(msg);
        if (!cmdOpt) {
            queueWsText(conn, R"({"event":"error","msg":"invalid json"})");
            return;
        }
        ClientCommand& cmd = *cmdOpt;
        if (cmd.accountId != 0) {
            conn.accountId = cmd.accountId;
            accountToFd_[cmd.accountId] = conn.fd;
        } else if (conn.accountId != 0) {
            cmd.accountId = conn.accountId;
        }

        if (cmd.op == "auth") {
            if (conn.accountId == 0) {
                queueWsText(conn, R"({"event":"error","msg":"missing accountId"})");
            } else {
                queueWsText(conn, R"({"event":"auth_ok","accountId":)" + std::to_string(conn.accountId) + "}");
            }
            return;
        }

        if (cmd.op == "ping") {
            queueWsText(conn, R"({"event":"pong"})");
            return;
        }

        if (!router_.routeCommand(cmd)) {
            queueWsText(conn, R"({"event":"error","msg":"route failed"})");
        }
    }

    void dispatchShardEvents() {
        router_.drainEvents(256, [this](const ShardEvent& se) {
            const std::string_view symbol = router_.symbolName(se.symbolId);
            const OrderBookEvent& ev = se.event;
            switch (ev.type) {
                case EventType::Trade: {
                    const TradeEvent& t = ev.trade;
                    sendToAccount(t.makerAccountId, formatTradeJson(symbol, t, "maker"));
                    sendToAccount(t.takerAccountId, formatTradeJson(symbol, t, "taker"));
                    break;
                }
                case EventType::OrderAccepted:
                    sendToAccount(se.accountId, formatAcceptedJson(symbol, ev.accepted));
                    break;
                case EventType::OrderCancelled:
                    sendToAccount(se.accountId, formatCancelledJson(symbol, ev.cancelled));
                    break;
                case EventType::OrderModified:
                    sendToAccount(se.accountId, formatModifiedJson(symbol, ev.modified));
                    break;
                case EventType::OrderRejected:
                    sendToAccount(se.accountId, formatRejectedJson(symbol, ev.rejected));
                    break;
            }
        });
    }

    void sendToAccount(AccountId accountId, std::string_view json) {
        if (accountId == 0) return;
        auto fdIt = accountToFd_.find(accountId);
        if (fdIt == accountToFd_.end()) return;
        auto connIt = clients_.find(fdIt->second);
        if (connIt == clients_.end()) return;
        queueWsText(connIt->second, json);
    }

    void queueWsText(ClientConn& conn, std::string_view json) {
        conn.sendBuf.append(ws_detail::encodeWsFrame(0x1, json));
        (void)flushSend(conn.fd);
    }

    bool flushSend(int fd) {
        auto it = clients_.find(fd);
        if (it == clients_.end()) return false;
        ClientConn& conn = it->second;
        while (!conn.sendBuf.empty()) {
            const ssize_t n = ::send(fd, conn.sendBuf.data(), conn.sendBuf.size(), 0);
            if (n > 0) {
                conn.sendBuf.erase(0, static_cast<std::size_t>(n));
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                return true;
            } else {
                return false;
            }
        }
        return true;
    }

    void closeClient(int fd) {
        auto it = clients_.find(fd);
        if (it != clients_.end()) {
            if (it->second.accountId != 0) {
                auto accIt = accountToFd_.find(it->second.accountId);
                if (accIt != accountToFd_.end() && accIt->second == fd) {
                    accountToFd_.erase(accIt);
                }
            }
            ::close(fd);
            clients_.erase(it);
        }
    }

    RouterT& router_;
    int listenFd_{-1};
    std::uint16_t boundPort_{0};
    std::atomic<bool> running_{false};
    std::thread ioThread_;
    std::unordered_map<int, ClientConn> clients_;
    std::unordered_map<AccountId, int> accountToFd_;
};

using WsGateway = WsGatewayT<RouterSequencer>;

} // namespace orderbook::router
