#include "router/json_codec.hpp"
#include "router/router_sequencer.hpp"
#include "router/ws_gateway.hpp"

#include <nlohmann/json.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << "CHECK failed at " << __FILE__ << ":" << __LINE__       \
                      << ": " << #cond << "\n";                                  \
            std::abort();                                                        \
        }                                                                        \
    } while (false)

using namespace orderbook;
using namespace orderbook::router;

namespace {

class TestWsClient {
public:
    ~TestWsClient() { close(); }

    bool connectAndHandshake(std::uint16_t port) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) return false;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            close();
            return false;
        }

        const std::string req =
            "GET / HTTP/1.1\r\n"
            "Host: 127.0.0.1\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n";

        if (!sendAll(req.data(), req.size())) return false;

        std::string resp;
        char buf[1024];
        while (resp.find("\r\n\r\n") == std::string::npos) {
            const ssize_t n = ::recv(fd_, buf, sizeof(buf), 0);
            if (n <= 0) return false;
            resp.append(buf, static_cast<std::size_t>(n));
        }
        return resp.find("101 Switching Protocols") != std::string::npos;
    }

    bool sendText(std::string_view text) {
        std::string frame;
        frame.push_back(static_cast<char>(0x81)); // FIN=1, Text=0x1
        const std::size_t len = text.size();
        if (len < 126) {
            frame.push_back(static_cast<char>(0x80 | len)); // Masked=1
        } else {
            frame.push_back(static_cast<char>(0x80 | 126));
            frame.push_back(static_cast<char>((len >> 8) & 0xFF));
            frame.push_back(static_cast<char>(len & 0xFF));
        }
        const std::uint8_t mask[4] = {0x12, 0x34, 0x56, 0x78};
        frame.append(reinterpret_cast<const char*>(mask), 4);
        for (std::size_t i = 0; i < len; ++i) {
            frame.push_back(static_cast<char>(static_cast<std::uint8_t>(text[i]) ^ mask[i & 3U]));
        }
        return sendAll(frame.data(), frame.size());
    }

    std::string recvText(int timeoutMs = 2000) {
        timeval tv{};
        tv.tv_sec = timeoutMs / 1000;
        tv.tv_usec = (timeoutMs % 1000) * 1000;
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        while (true) {
            if (auto msg = tryDecodeFrame()) {
                return *msg;
            }
            char buf[4096];
            const ssize_t n = ::recv(fd_, buf, sizeof(buf), 0);
            if (n <= 0) return {};
            recvBuf_.append(buf, static_cast<std::size_t>(n));
        }
    }

    void close() {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

private:
    bool sendAll(const char* data, std::size_t len) {
        std::size_t sent = 0;
        while (sent < len) {
            const ssize_t n = ::send(fd_, data + sent, len - sent, 0);
            if (n <= 0) return false;
            sent += static_cast<std::size_t>(n);
        }
        return true;
    }

    std::optional<std::string> tryDecodeFrame() {
        if (recvBuf_.size() < 2) return std::nullopt;
        const auto* b = reinterpret_cast<const std::uint8_t*>(recvBuf_.data());
        std::uint64_t len = b[1] & 0x7FU;
        std::size_t offset = 2;
        if (len == 126) {
            if (recvBuf_.size() < 4) return std::nullopt;
            len = (static_cast<std::uint64_t>(b[2]) << 8) | b[3];
            offset = 4;
        }
        if (recvBuf_.size() < offset + len) return std::nullopt;
        std::string out(recvBuf_.data() + offset, static_cast<std::size_t>(len));
        recvBuf_.erase(0, offset + static_cast<std::size_t>(len));
        return out;
    }

    int fd_{-1};
    std::string recvBuf_;
};

} // namespace

static void testRouterSequencerSharding() {
    RouterSequencer router(2, 0); // Exercise CPU core affinity on shard worker threads
    router.pinSymbolToShard("BTC-USDT", 0);
    router.pinSymbolToShard("ETH-USDT", 1);
    CHECK(router.shardForSymbol("BTC-USDT") == 0);
    CHECK(router.shardForSymbol("ETH-USDT") == 1);

    router.start();
    CHECK(router.routeSubmit("BTC-USDT", {1, 10, Side::Sell, OrderType::Limit, 10000, 5}));
    CHECK(router.routeSubmit("BTC-USDT", {2, 20, Side::Buy, OrderType::Limit, 10000, 5}));
    CHECK(router.routeSubmit("ETH-USDT", {3, 30, Side::Buy, OrderType::Limit, 2000, 10}));
    CHECK(router.currentSequence() == 3);

    std::vector<ShardEvent> events;
    for (int i = 0; i < 100 && events.size() < 4; ++i) {
        router.drainEvents(64, [&](const ShardEvent& se) { events.push_back(se); });
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    router.stop();

    bool sawBtcTrade = false;
    for (const auto& se : events) {
        if (se.event.type == EventType::Trade && router.symbolName(se.symbolId) == "BTC-USDT") {
            sawBtcTrade = true;
            CHECK(se.event.trade.makerAccountId == 10);
            CHECK(se.event.trade.takerAccountId == 20);
            CHECK(se.event.trade.qty == 5);
        }
    }
    CHECK(sawBtcTrade);
    CHECK(router.activeRouteCount() == 1); // Only resting ETH-USDT order #3 remains
}

static void testJsonCodecNlohmann() {
    const auto cmdOpt = parseClientCommand(R"({
        "op": "submit",
        "symbol": "BTC-USDT",
        "orderId": 888,
        "accountId": 42,
        "side": "SELL",
        "type": "LIMIT",
        "price": 65000,
        "qty": 12,
        "tif": "PostOnly",
        "stp": "cancel_resting",
        "extraMeta": {"tag": "ignored"}
    })");
    CHECK(cmdOpt.has_value());
    CHECK(cmdOpt->op == "submit");
    CHECK(cmdOpt->symbol == "BTC-USDT");
    CHECK(cmdOpt->orderId == 888);
    CHECK(cmdOpt->accountId == 42);
    CHECK(cmdOpt->side == Side::Sell);
    CHECK(cmdOpt->type == OrderType::Limit);
    CHECK(cmdOpt->price == 65000);
    CHECK(cmdOpt->qty == 12);
    CHECK(cmdOpt->tif == TimeInForce::PostOnly);
    CHECK(cmdOpt->stp == StpMode::CancelResting);

    // Invalid JSON, non-object JSON, negative uint64, or unknown enum must return nullopt
    CHECK(!parseClientCommand("{bad json").has_value());
    CHECK(!parseClientCommand("[1, 2, 3]").has_value());
    CHECK(!parseClientCommand(R"({"op":"submit","price":-10})").has_value());
    CHECK(!parseClientCommand(R"({"op":"submit","side":"invalid"})").has_value());

    const TradeEvent te{99, 1001, 1002, 10, 20, Side::Buy, 50000, 3, 7, 0};
    const auto tradeDoc = nlohmann::json::parse(formatTradeJson("BTC-USDT", te, "maker"));
    CHECK(tradeDoc["event"] == "trade");
    CHECK(tradeDoc["symbol"] == "BTC-USDT");
    CHECK(tradeDoc["sequence"] == 99);
    CHECK(tradeDoc["makerOrderId"] == 1001);
    CHECK(tradeDoc["takerOrderId"] == 1002);
    CHECK(tradeDoc["price"] == 50000);
    CHECK(tradeDoc["qty"] == 3);
    CHECK(tradeDoc["role"] == "maker");
}

static void testWebSocketEndToEndMakerTakerNotification() {
    RouterSequencer router(2);
    router.pinSymbolToShard("BTC-USDT", 0);
    router.start();

    WsGateway gateway(router);
    CHECK(gateway.start(0, "127.0.0.1"));
    const std::uint16_t port = gateway.port();
    CHECK(port > 0);

    TestWsClient maker;
    TestWsClient taker;
    CHECK(maker.connectAndHandshake(port));
    CHECK(taker.connectAndHandshake(port));

    // Verify Ping / Pong and invalid JSON handling over uWebSockets + nlohmann/json
    CHECK(maker.sendText(R"({"op":"ping"})"));
    CHECK(nlohmann::json::parse(maker.recvText())["event"] == "pong");
    CHECK(maker.sendText("not-a-json"));
    const auto errDoc = nlohmann::json::parse(maker.recvText());
    CHECK(errDoc["event"] == "error");
    CHECK(errDoc["msg"] == "invalid json");

    // Authenticate taker first so its connection is bound to accountId=20
    CHECK(taker.sendText(R"({"op":"auth","accountId":20})"));
    const auto authDoc = nlohmann::json::parse(taker.recvText());
    CHECK(authDoc["event"] == "auth_ok");
    CHECK(authDoc["accountId"] == 20);

    // 1. Maker (accountId=10) submits resting sell 10 @ 10000
    CHECK(maker.sendText(
        R"({"op":"submit","orderId":101,"accountId":10,"symbol":"BTC-USDT","side":"sell","type":"limit","price":10000,"qty":10,"tif":"GTC"})"));
    const auto makerAccepted = nlohmann::json::parse(maker.recvText());
    CHECK(makerAccepted["event"] == "accepted");
    CHECK(makerAccepted["orderId"] == 101);

    // 2. Taker (accountId=20) submits matching buy 4 @ 10000
    CHECK(taker.sendText(
        R"({"op":"submit","orderId":102,"accountId":20,"symbol":"BTC-USDT","side":"buy","type":"limit","price":10000,"qty":4,"tif":"GTC"})"));

    const auto takerAccepted = nlohmann::json::parse(taker.recvText());
    const auto takerTrade = nlohmann::json::parse(taker.recvText());
    const auto makerTrade = nlohmann::json::parse(maker.recvText());

    CHECK(takerAccepted["event"] == "accepted");
    CHECK(takerTrade["event"] == "trade");
    CHECK(takerTrade["role"] == "taker");
    CHECK(takerTrade["qty"] == 4);

    CHECK(makerTrade["event"] == "trade");
    CHECK(makerTrade["role"] == "maker");
    CHECK(makerTrade["qty"] == 4);

    // 3. Maker modifies remaining qty from 6 -> 3
    CHECK(maker.sendText(
        R"({"op":"modify","orderId":101,"accountId":10,"price":10000,"qty":3})"));
    const auto makerMod = nlohmann::json::parse(maker.recvText());
    CHECK(makerMod["event"] == "modified");
    CHECK(makerMod["newQty"] == 3);

    // 3.5. Taker (accountId=20) attempts unauthorized cancel of Maker's order 101 -> rejected!
    CHECK(taker.sendText(R"({"op":"cancel","orderId":101,"accountId":20})"));
    const auto takerReject = nlohmann::json::parse(taker.recvText());
    CHECK(takerReject["event"] == "rejected");
    CHECK(router.activeRouteCount() == 1);

    // 4. Maker cancels order 101
    CHECK(maker.sendText(R"({"op":"cancel","orderId":101,"accountId":10})"));
    const auto makerCancel = nlohmann::json::parse(maker.recvText());
    CHECK(makerCancel["event"] == "cancelled");
    CHECK(makerCancel["remainingQty"] == 3);
    CHECK(router.activeRouteCount() == 0);

    maker.close();
    taker.close();
    gateway.stop();
    router.stop();
}

int main() {
    testJsonCodecNlohmann();
    testRouterSequencerSharding();
    testWebSocketEndToEndMakerTakerNotification();
    std::cout << "All Router & WebSocket integration tests passed!\n";
    return 0;
}
