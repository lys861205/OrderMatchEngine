#pragma once

#include "common/memory_prefault.hpp"

#include <atomic>
#include <cstddef>
#include <thread>

namespace orderbook {

/**
 * @brief Wait-free / Lock-free Single-Producer Single-Consumer (SPSC) RingBuffer.
 *
 * Optimizations:
 *  - Power-of-2 capacity for bitwise masking instead of modulo
 *  - 64-byte cache-line padding between head_ and tail_ to prevent false sharing
 *  - Cached head/tail indices to minimize cross-core atomic loads
 *  - Acquire/Release memory ordering (no seq_cst barriers)
 *  - HugePage / page-aligned heap backing with eager physical page pre-faulting & `mlock`
 *    (also avoids multi-megabyte stack overflow when Capacity * sizeof(T) >= 2 MB)
 */
template <typename T, std::size_t Capacity>
    requires ((Capacity >= 2) && ((Capacity & (Capacity - 1)) == 0))
class SpscRingBuffer {
public:
    SpscRingBuffer() : buffer_(Capacity) {}
    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

    void warmTlb() const noexcept { buffer_.warmTlb(); }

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
     * @brief Drain up to maxCount items in a batch (ideal for async Kafka / WAL / WS flushers).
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

    alignas(64) PrefaultedBuffer<T> buffer_;
};

} // namespace orderbook
