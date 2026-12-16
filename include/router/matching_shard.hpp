#pragma once

#include "common/cpu_affinity.hpp"
#include "common/ring_buffer.hpp"
#include "common/types.hpp"
#include "orderbook/order_book.hpp"
#include "orderbook/ring_buffer.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <unordered_map>

namespace orderbook::router {

enum class CommandType : std::uint8_t {
    Submit = 0,
    Cancel = 1,
    Modify = 2
};

struct alignas(64) ShardCommand {
    CommandType type{CommandType::Submit};
    SymbolId symbolId{0};
    SequenceId routerSeq{0};
    AccountId accountId{0};
    OrderId cancelOrderId{0};
    union {
        OrderRequest submit;
        ModifyOrderRequest modify;
    };

    ShardCommand() noexcept : type(CommandType::Submit), submit{} {}
};

static_assert(std::is_trivially_copyable_v<ShardCommand>);

struct alignas(64) ShardEvent {
    SymbolId symbolId{0};
    AccountId accountId{0}; // Target account for Accepted / Cancelled / Modified
    OrderBookEvent event{};
};

static_assert(std::is_trivially_copyable_v<ShardEvent>);

/**
 * @brief Single-threaded matching shard owning one or more Symbol OrderBooks.
 */
class MatchingShard {
public:
    static constexpr std::size_t kRingCapacity = 65536;

    explicit MatchingShard(std::size_t shardIndex, int cpuCore = -1)
        : shardIndex_(shardIndex), cpuCore_(cpuCore) {}

    void setCpuCore(int cpuCore) noexcept { cpuCore_ = cpuCore; }
    [[nodiscard]] int cpuCore() const noexcept { return cpuCore_; }
    [[nodiscard]] bool isPinned() const noexcept { return pinned_.load(std::memory_order_acquire); }

    ~MatchingShard() {
        stop();
    }

    MatchingShard(const MatchingShard&) = delete;
    MatchingShard& operator=(const MatchingShard&) = delete;

    void start() {
        if (running_.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        worker_ = std::thread([this]() { runLoop(); });
    }

    void stop() {
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    [[nodiscard]] bool tryPushCommand(const ShardCommand& cmd) noexcept {
        return inputRing_.tryPush(cmd);
    }

    void pushCommand(const ShardCommand& cmd) noexcept {
        inputRing_.push(cmd);
    }

    template <typename Fn>
    std::size_t drainEvents(std::size_t maxCount, Fn&& fn) {
        return outputRing_.popBatch(maxCount, std::forward<Fn>(fn));
    }

    [[nodiscard]] std::size_t shardIndex() const noexcept { return shardIndex_; }

    /**
     * @brief Pre-allocate and pre-fault an OrderBook for `symbolId` before starting the matching loop,
     *        avoiding first-order cold construction on the matching hot path.
     */
    void preallocateSymbol(SymbolId symbolId,
                           std::size_t initialOrderCapacity = 65536,
                           std::size_t initialLimitCapacity = 4096,
                           PriceLadderConfig ladderCfg = {}) {
        books_.try_emplace(symbolId, initialOrderCapacity, initialLimitCapacity, ladderCfg);
    }

private:
    class ShardListener {
    public:
        ShardListener(SpscRingBuffer<ShardEvent, kRingCapacity>& out,
                      SymbolId symbolId,
                      AccountId accountId) noexcept
            : out_(out), symbolId_(symbolId), accountId_(accountId) {}

        void onOrderAccepted(const OrderAcceptedEvent& e) noexcept {
            out_.push(ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onTrade(const TradeEvent& e) noexcept {
            out_.push(ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderCancelled(const OrderCancelledEvent& e) noexcept {
            out_.push(ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderModified(const OrderModifiedEvent& e) noexcept {
            out_.push(ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderRejected(const OrderRejectedEvent& e) noexcept {
            out_.push(ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

    private:
        SpscRingBuffer<ShardEvent, kRingCapacity>& out_;
        SymbolId symbolId_;
        AccountId accountId_;
    };

    void runLoop() {
        if (cpuCore_ >= 0) {
            pinned_.store(pinCurrentThreadToCore(cpuCore_), std::memory_order_release);
        }
        // Warm dTLB entries for input/output ring buffers & pre-registered books on the pinned core
        inputRing_.warmTlb();
        outputRing_.warmTlb();
        for (const auto& [symId, book] : books_) {
            (void)symId;
            book.warmMemory();
        }

        ShardCommand cmd;
        while (running_.load(std::memory_order_acquire) || !inputRing_.empty()) {
            if (!inputRing_.tryPop(cmd)) {
                std::this_thread::yield();
                continue;
            }
            processCommand(cmd);
        }
    }

    void processCommand(const ShardCommand& cmd) {
        auto [it, inserted] = books_.try_emplace(cmd.symbolId, 65536, 4096);
        OrderBook& book = it->second;
        ShardListener listener(outputRing_, cmd.symbolId, cmd.accountId);

        switch (cmd.type) {
            case CommandType::Submit:
                book.submitOrder(cmd.submit, listener);
                break;
            case CommandType::Cancel:
                book.cancelOrder(cmd.cancelOrderId, cmd.accountId, listener);
                break;
            case CommandType::Modify:
                book.modifyOrder(cmd.modify, listener);
                break;
        }
    }

    std::size_t shardIndex_;
    int cpuCore_{-1};
    std::atomic<bool> pinned_{false};
    std::atomic<bool> running_{false};
    std::thread worker_;
    SpscRingBuffer<ShardCommand, kRingCapacity> inputRing_;
    SpscRingBuffer<ShardEvent, kRingCapacity> outputRing_;
    std::unordered_map<SymbolId, OrderBook> books_;
};

} // namespace orderbook::router
