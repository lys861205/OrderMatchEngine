#include "common/memory_prefault.hpp"
#include "router/router_sequencer.hpp"
#include "router/ws_gateway.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>

namespace {
std::atomic<bool> gStop{false};
void handleSignal(int) {
    gStop.store(true, std::memory_order_release);
}
} // namespace

int main(int argc, char* argv[]) {
    std::uint16_t port = 8080;
    int baseCpuCore = -1;
    if (argc > 1) {
        port = static_cast<std::uint16_t>(std::stoi(argv[1]));
    }
    if (argc > 2) {
        baseCpuCore = std::stoi(argv[2]);
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    const bool memLocked = orderbook::lockProcessMemory();
    (void)memLocked;

    orderbook::router::RouterSequencer router(2, baseCpuCore);
    router.pinSymbolToShard("BTC-USDT", 0);
    router.pinSymbolToShard("ETH-USDT", 1);
    router.start();

    orderbook::router::WsGateway gateway(router);
    if (!gateway.start(port, "127.0.0.1")) {
        std::cerr << "Failed to start WebSocket Gateway on port " << port << "\n";
        return 1;
    }

    std::cout << "OrderMatch WebSocket Gateway listening on ws://127.0.0.1:" << gateway.port()
              << " (shards=" << router.shardCount() << ")\n";
    std::cout << "Press Ctrl+C to stop...\n";

    while (!gStop.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    gateway.stop();
    router.stop();
    return 0;
}
