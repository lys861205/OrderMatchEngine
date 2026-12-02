#pragma once

#include "orderbook/types.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <variant>

namespace orderbook {

enum class EventType : std::uint8_t {
    OrderAccepted = 0,
    Trade = 1,
    OrderCancelled = 2,
    OrderModified = 3
};

/**
 * @brief Flat, trivially-copyable event envelope stored inside the lock-free RingBuffer.
 */
struct alignas(64) OrderBookEvent {
    EventType type{EventType::OrderAccepted};
    union {
        OrderAcceptedEvent accepted;
        TradeEvent trade;
        OrderCancelledEvent cancelled;
        OrderModifiedEvent modified;
    };

    OrderBookEvent() noexcept : type(EventType::OrderAccepted), accepted{} {}
    explicit OrderBookEvent(const OrderAcceptedEvent& e) noexcept
        : type(EventType::OrderAccepted), accepted(e) {}
    explicit OrderBookEvent(const TradeEvent& e) noexcept
        : type(EventType::Trade), trade(e) {}
    explicit OrderBookEvent(const OrderCancelledEvent& e) noexcept
        : type(EventType::OrderCancelled), cancelled(e) {}
    explicit OrderBookEvent(const OrderModifiedEvent& e) noexcept
        : type(EventType::OrderModified), modified(e) {}
};

static_assert(std::is_trivially_copyable_v<OrderBookEvent>,
              "OrderBookEvent must be trivially copyable for lock-free ring buffer");

/**
 * @brief Wait-free / Lock-free Single-Producer Single-Consumer (SPSC) RingBuffer.
 *
 * Optimizations:
 *  - Power-of-2 capacity for bitwise masking instead of modulo
 *  - 64-byte cache-line padding between head_ and tail_ to prevent false sharing
 *  - Cached head/tail indices to minimize cross-core atomic loads
 *  - Acquire/Release memory ordering (no seq_cst barriers)
 */
template <typename T, std::size_t Capacity>
    requires ((Capacity >= 2) && ((Capacity & (Capacity - 1)) == 0))
class SpscRingBuffer {
public:
    SpscRingBuffer() = default;
    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

    [[nodiscard]] bool tryPush(const T& item) noexcept {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        const std::size_t nextHead = (head + 1) & kMask;

        if (nextHead == cachedTail_) [[unlikely]] {
            cachedTail_ = tail_.load(std::memory_order_acquire);
            if (nextHead == cachedTail_) {
                return false; // Full
            }
        }

        buffer_[head] = item;
        head_.store(nextHead, std::memory_order_release);
        return true;
    }

    void push(const T& item) noexcept {
        while (!tryPush(item)) [[unlikely]] {
            std::this_thread::yield();
        }
    }

    [[nodiscard]] bool tryPop(T& out) noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);

        if (tail == cachedHead_) [[unlikely]] {
            cachedHead_ = head_.load(std::memory_order_acquire);
            if (tail == cachedHead_) {
                return false; // Empty
            }
        }

        out = buffer_[tail];
        tail_.store((tail + 1) & kMask, std::memory_order_release);
        return true;
    }

    /**
     * @brief Drain up to maxCount items in a batch (ideal for async Kafka / WAL flushers).
     */
    template <typename Fn>
    std::size_t popBatch(std::size_t maxCount, Fn&& fn) {
        std::size_t count = 0;
        T item;
        while (count < maxCount && tryPop(item)) {
            fn(item);
            ++count;
        }
        return count;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::size_t sizeApprox() const noexcept {
        const std::size_t h = head_.load(std::memory_order_acquire);
        const std::size_t t = tail_.load(std::memory_order_acquire);
        return (h - t) & kMask;
    }

    static constexpr std::size_t capacity() noexcept { return Capacity - 1; }

private:
    static constexpr std::size_t kMask = Capacity - 1;

    // Producer-owned cache line
    alignas(64) std::atomic<std::size_t> head_{0};
    std::size_t cachedTail_{0};

    // Consumer-owned cache line
    alignas(64) std::atomic<std::size_t> tail_{0};
    std::size_t cachedHead_{0};

    alignas(64) std::array<T, Capacity> buffer_{};
};

/**
 * @brief OrderBookListener that pushes events into a lock-free SPSC RingBuffer.
 */
template <std::size_t Capacity = 65536>
class RingBufferListener {
public:
    explicit RingBufferListener(SpscRingBuffer<OrderBookEvent, Capacity>& ringBuffer) noexcept
        : ring_(ringBuffer) {}

    void onOrderAccepted(const OrderAcceptedEvent& e) noexcept {
        ring_.push(OrderBookEvent{e});
    }

    void onTrade(const TradeEvent& e) noexcept {
        ring_.push(OrderBookEvent{e});
    }

    void onOrderCancelled(const OrderCancelledEvent& e) noexcept {
        ring_.push(OrderBookEvent{e});
    }

    void onOrderModified(const OrderModifiedEvent& e) noexcept {
        ring_.push(OrderBookEvent{e});
    }

private:
    SpscRingBuffer<OrderBookEvent, Capacity>& ring_;
};

} // namespace orderbook
