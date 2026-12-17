#pragma once

#include "router/json_codec.hpp"
#include "router/router_sequencer.hpp"

#include <App.h>
#include <libusockets.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>

namespace orderbook::router {

/**
 * @brief High-performance C++20 WebSocket Gateway powered by uWebSockets & nlohmann/json.
 *
 * Accepts client WebSocket connections, parses JSON order commands, routes them
 * into RouterSequencer (or RaftCommandRouter), and pushes execution/trade
 * notifications back to the involved Maker and Taker client WebSocket sessions.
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
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }

        std::promise<bool> readyPromise;
        std::future<bool> readyFuture = readyPromise.get_future();
        const std::string host = (bindIp != nullptr) ? bindIp : "127.0.0.1";

        ioThread_ = std::thread([this, port, host, p = std::move(readyPromise)]() mutable {
            runEventLoop(port, host, std::move(p));
        });

        const bool started = readyFuture.get();
        if (!started && ioThread_.joinable()) {
            ioThread_.join();
        }
        return started;
    }

    void stop() {
        uWS::Loop* loop = nullptr;
        std::function<void()> shutdownFn;
        {
            std::lock_guard<std::mutex> lock(stateMutex_);
            if (!running_.exchange(false, std::memory_order_acq_rel)) {
                if (ioThread_.joinable()) {
                    ioThread_.join();
                }
                return;
            }
            loop = loop_;
            shutdownFn = std::move(stopFn_);
        }

        if (loop != nullptr && shutdownFn) {
            loop->defer([fn = std::move(shutdownFn)]() mutable {
                fn();
            });
        }
        if (ioThread_.joinable()) {
            ioThread_.join();
        }
    }

    [[nodiscard]] std::uint16_t port() const noexcept {
        return boundPort_.load(std::memory_order_acquire);
    }

private:
    struct PerSocketData {
        AccountId accountId{0};
    };

    using WsConn = uWS::WebSocket<false, true, PerSocketData>;

    void runEventLoop(std::uint16_t requestedPort,
                      const std::string& host,
                      std::promise<bool> readyPromise) {
        uWS::Loop* loop = uWS::Loop::get();
        uWS::App app;
        us_listen_socket_t* listenSocket = nullptr;

        uWS::App::WebSocketBehavior<PerSocketData> behavior{};
        behavior.compression = uWS::DISABLED;
        behavior.maxPayloadLength = 64 * 1024;
        behavior.idleTimeout = 120;
        behavior.maxBackpressure = 1024 * 1024;
        behavior.open = [](WsConn* ws) {
            ws->getUserData()->accountId = 0;
        };
        behavior.message = [this](WsConn* ws, std::string_view message, uWS::OpCode opCode) {
            if (opCode == uWS::OpCode::TEXT) {
                handleJsonMessage(ws, message);
            }
        };
        behavior.close = [this](WsConn* ws, int /*code*/, std::string_view /*message*/) {
            const AccountId acct = ws->getUserData()->accountId;
            if (acct != 0) {
                auto it = accountToWs_.find(acct);
                if (it != accountToWs_.end() && it->second == ws) {
                    accountToWs_.erase(it);
                }
            }
        };

        app.ws<PerSocketData>("/*", std::move(behavior))
           .listen(host, static_cast<int>(requestedPort), [&](us_listen_socket_t* sock) {
               listenSocket = sock;
           });

        if (listenSocket == nullptr) {
            boundPort_.store(0, std::memory_order_release);
            readyPromise.set_value(false);
            return;
        }

        const int actualPort =
            us_socket_local_port(0, reinterpret_cast<us_socket_t*>(listenSocket));
        boundPort_.store(
            actualPort > 0 ? static_cast<std::uint16_t>(actualPort) : requestedPort,
            std::memory_order_release);

        // 1ms repeating non-fallthrough timer to drain asynchronous shard events
        us_timer_t* drainTimer =
            us_create_timer(reinterpret_cast<us_loop_t*>(loop), 0, sizeof(WsGatewayT*));
        WsGatewayT* self = this;
        std::memcpy(us_timer_ext(drainTimer), &self, sizeof(WsGatewayT*));
        us_timer_set(
            drainTimer,
            [](us_timer_t* t) {
                WsGatewayT* gw = nullptr;
                std::memcpy(&gw, us_timer_ext(t), sizeof(WsGatewayT*));
                if (gw != nullptr) {
                    gw->dispatchShardEvents();
                }
            },
            1,
            1);

        // Also drain immediately at the end of every I/O loop iteration
        loop->addPostHandler(this, [this](uWS::Loop*) {
            dispatchShardEvents();
        });

        {
            std::lock_guard<std::mutex> lock(stateMutex_);
            loop_ = loop;
            stopFn_ = [this, loop, &app, &drainTimer]() {
                if (drainTimer != nullptr) {
                    us_timer_close(drainTimer);
                    drainTimer = nullptr;
                }
                loop->removePostHandler(this);
                accountToWs_.clear();
                app.close();
            };
            running_.store(true, std::memory_order_release);
        }

        readyPromise.set_value(true);
        app.run();

        {
            std::lock_guard<std::mutex> lock(stateMutex_);
            if (drainTimer != nullptr) {
                us_timer_close(drainTimer);
                drainTimer = nullptr;
            }
            loop->removePostHandler(this);
            accountToWs_.clear();
            stopFn_ = nullptr;
            loop_ = nullptr;
            running_.store(false, std::memory_order_release);
        }
    }

    void handleJsonMessage(WsConn* ws, std::string_view msg) {
        auto cmdOpt = parseClientCommand(msg);
        if (!cmdOpt) {
            ws->send(formatErrorJson("invalid json"), uWS::OpCode::TEXT);
            return;
        }

        ClientCommand& cmd = *cmdOpt;
        PerSocketData* userData = ws->getUserData();
        if (cmd.accountId != 0) {
            if (userData->accountId != 0 && userData->accountId != cmd.accountId) {
                auto oldIt = accountToWs_.find(userData->accountId);
                if (oldIt != accountToWs_.end() && oldIt->second == ws) {
                    accountToWs_.erase(oldIt);
                }
            }
            userData->accountId = cmd.accountId;
            accountToWs_[cmd.accountId] = ws;
        } else if (userData->accountId != 0) {
            cmd.accountId = userData->accountId;
        }

        if (cmd.op == "auth") {
            if (userData->accountId == 0) {
                ws->send(formatErrorJson("missing accountId"), uWS::OpCode::TEXT);
            } else {
                ws->send(formatAuthOkJson(userData->accountId), uWS::OpCode::TEXT);
            }
            return;
        }

        if (cmd.op == "ping") {
            ws->send(formatPongJson(), uWS::OpCode::TEXT);
            return;
        }

        if (!router_.routeCommand(cmd)) {
            ws->send(formatErrorJson("route failed"), uWS::OpCode::TEXT);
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
        auto it = accountToWs_.find(accountId);
        if (it == accountToWs_.end() || it->second == nullptr) return;
        it->second->send(json, uWS::OpCode::TEXT);
    }

    RouterT& router_;
    std::atomic<std::uint16_t> boundPort_{0};
    std::atomic<bool> running_{false};
    std::mutex stateMutex_;
    uWS::Loop* loop_{nullptr};
    std::function<void()> stopFn_;
    std::thread ioThread_;
    std::unordered_map<AccountId, WsConn*> accountToWs_;
};

using WsGateway = WsGatewayT<RouterSequencer>;

} // namespace orderbook::router
