#include "common/memory_prefault.hpp"
#include "orderbook/order_book.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <random>
#include <vector>

using namespace orderbook;

namespace {

enum class OpKind : std::uint8_t {
    SubmitLimit,
    SubmitMarket,
    Cancel
};

struct BenchOp {
    OpKind kind;
    OrderRequest req;
    OrderId cancelId{0};
};

} // namespace

int main() {
    (void)lockProcessMemory();

    constexpr std::size_t kNumOps = 1'000'000;
    std::vector<BenchOp> ops;
    ops.reserve(kNumOps);

    std::mt19937_64 rng(20261202);
    std::uniform_int_distribution<int> kindDist(0, 99);
    std::uniform_int_distribution<Price> priceDist(9900, 10100);
    std::uniform_int_distribution<Quantity> qtyDist(1, 50);

    OrderId nextId = 1;
    std::vector<OrderId> activePool;
    activePool.reserve(100000);

    for (std::size_t i = 0; i < kNumOps; ++i) {
        int r = kindDist(rng);
        if (r < 50 || activePool.empty()) {
            Side side = (i % 2 == 0) ? Side::Buy : Side::Sell;
            OrderId id = nextId++;
            ops.push_back(BenchOp{
                .kind = OpKind::SubmitLimit,
                .req = {id, 1, side, OrderType::Limit, priceDist(rng), qtyDist(rng)}
            });
            activePool.push_back(id);
        } else if (r < 55) {
            Side side = (i % 2 == 0) ? Side::Buy : Side::Sell;
            ops.push_back(BenchOp{
                .kind = OpKind::SubmitMarket,
                .req = {nextId++, 1, side, OrderType::Market, 0, qtyDist(rng)}
            });
        } else {
            std::uniform_int_distribution<std::size_t> idxDist(0, activePool.size() - 1);
            std::size_t idx = idxDist(rng);
            OrderId cid = activePool[idx];
            activePool[idx] = activePool.back();
            activePool.pop_back();
            ops.push_back(BenchOp{
                .kind = OpKind::Cancel,
                .req = {},
                .cancelId = cid
            });
        }
    }

    // Warmup pass (pre-warms instruction cache & branch predictor)
    {
        OrderBook warmupBook(1 << 16, 4096);
        NoOpListener warmListener;
        const std::size_t warmOps = std::min<std::size_t>(kNumOps, 50'000);
        for (std::size_t i = 0; i < warmOps; ++i) {
            const auto& op = ops[i];
            if (op.kind == OpKind::Cancel) {
                warmupBook.cancelOrder(op.cancelId, warmListener);
            } else {
                warmupBook.submitOrder(op.req, warmListener);
            }
        }
    }

    // Pass 1: Pure uninstrumented throughput (no per-op clock overhead)
    double rawElapsedSec = 0.0;
    std::size_t rawRemaining = 0;
    {
        OrderBook rawBook(1 << 19, 16384);
        NoOpListener rawListener;
        const auto rawStart = std::chrono::steady_clock::now();
        for (const auto& op : ops) {
            switch (op.kind) {
                case OpKind::SubmitLimit:
                case OpKind::SubmitMarket:
                    rawBook.submitOrder(op.req, rawListener);
                    break;
                case OpKind::Cancel:
                    rawBook.cancelOrder(op.cancelId, rawListener);
                    break;
            }
        }
        const auto rawEnd = std::chrono::steady_clock::now();
        rawElapsedSec = std::chrono::duration<double>(rawEnd - rawStart).count();
        rawRemaining = rawBook.activeOrderCount();
    }

    // Pass 2: Per-operation latency distribution
    OrderBook book(1 << 19, 16384);
    NoOpListener listener;
    std::vector<std::uint64_t> latenciesNs;
    latenciesNs.reserve(kNumOps);

    const auto totalStart = std::chrono::steady_clock::now();
    for (const auto& op : ops) {
        const auto t0 = std::chrono::steady_clock::now();
        switch (op.kind) {
            case OpKind::SubmitLimit:
            case OpKind::SubmitMarket:
                book.submitOrder(op.req, listener);
                break;
            case OpKind::Cancel:
                book.cancelOrder(op.cancelId, listener);
                break;
        }
        const auto t1 = std::chrono::steady_clock::now();
        latenciesNs.push_back(
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count())
        );
    }
    const auto totalEnd = std::chrono::steady_clock::now();

    const double elapsedSec = std::chrono::duration<double>(totalEnd - totalStart).count();
    const double throughput = static_cast<double>(kNumOps) / elapsedSec;
    const double rawThroughput = static_cast<double>(kNumOps) / rawElapsedSec;
    const double rawAvgNs = (rawElapsedSec * 1e9) / static_cast<double>(kNumOps);

    std::sort(latenciesNs.begin(), latenciesNs.end());
    auto pct = [&](double p) -> std::uint64_t {
        const std::size_t idx = static_cast<std::size_t>(p * static_cast<double>(latenciesNs.size() - 1));
        return latenciesNs[idx];
    };

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "=== OrderBook Benchmark (" << kNumOps << " ops) ===\n";
    std::cout << "Raw time (no timer) : " << rawElapsedSec << " s\n";
    std::cout << "Raw throughput      : " << (rawThroughput / 1e6) << " M ops/sec (" << rawAvgNs << " ns/op avg)\n";
    std::cout << "Instrumented time   : " << elapsedSec << " s (" << (throughput / 1e6) << " M ops/sec)\n";
    std::cout << "Latency p50         : " << pct(0.50) << " ns\n";
    std::cout << "Latency p95         : " << pct(0.95) << " ns\n";
    std::cout << "Latency p99         : " << pct(0.99) << " ns\n";
    std::cout << "Latency p99.9       : " << pct(0.999) << " ns\n";
    std::cout << "Active orders remaining: " << book.activeOrderCount() << " (verified=" << rawRemaining << ")\n";

    return 0;
}
