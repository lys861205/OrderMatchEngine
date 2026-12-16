#pragma once

#include "common/memory_prefault.hpp"

#include <bit>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace orderbook {

/**
 * @brief Pre-allocated open-addressing flat hash map with backward-shift deletion.
 *
 * Designed for low-latency hot paths (`OrderId -> Order*`, `Price -> Limit*`):
 *  - HugePage / page-aligned backing + physical page pre-faulting & `mlock` at startup
 *  - Zero heap allocations on insert/find/erase once pre-sized
 *  - 16-byte key/value slots (4 slots per 64-byte CPU cache line)
 *  - SplitMix64 hash finalizer prevents clustering on sequential IDs or tick-aligned prices
 *  - Knuth Algorithm R backward-shift deletion avoids tombstones and long-run probe degradation
 */
template <typename Key, typename Value, Key EmptyKey = Key{0}>
    requires (std::is_integral_v<Key> && sizeof(Key) <= 8)
class FlatHashMap {
public:
    static constexpr std::size_t kNpos = ~static_cast<std::size_t>(0);

    struct Slot {
        Key key{EmptyKey};
        Value value{};
    };

    explicit FlatHashMap(std::size_t expectedElements = 1024) {
        const std::size_t minCap = expectedElements < 8 ? 16 : expectedElements * 2;
        capacity_ = std::bit_ceil(minCap);
        mask_ = capacity_ - 1;
        slots_ = PrefaultedBuffer<Slot>(capacity_);
    }

    FlatHashMap(const FlatHashMap&) = delete;
    FlatHashMap& operator=(const FlatHashMap&) = delete;
    FlatHashMap(FlatHashMap&&) noexcept = default;
    FlatHashMap& operator=(FlatHashMap&&) noexcept = default;

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] BackingMode backingMode() const noexcept { return slots_.backingMode(); }
    [[nodiscard]] bool isMemoryLocked() const noexcept { return slots_.isLocked(); }

    void warmTlb() const noexcept { slots_.warmTlb(); }

    [[nodiscard]] bool contains(Key key) const noexcept {
        return findSlot(key) != kNpos;
    }

    [[nodiscard]] Value findVal(Key key) const noexcept {
        const std::size_t idx = findSlot(key);
        return idx != kNpos ? slots_[idx].value : Value{};
    }

    [[nodiscard]] std::size_t findSlot(Key key) const noexcept {
        if (key == EmptyKey) [[unlikely]] {
            return kNpos;
        }
        std::size_t idx = hashKey(key) & mask_;
        while (true) {
            const Key k = slots_[idx].key;
            if (k == key) [[likely]] {
                return idx;
            }
            if (k == EmptyKey) {
                return kNpos;
            }
            idx = (idx + 1) & mask_;
        }
    }

    [[nodiscard]] Value valueAt(std::size_t slotIdx) const noexcept {
        return slots_[slotIdx].value;
    }

    bool emplace(Key key, Value value) {
        if (key == EmptyKey) [[unlikely]] {
            return false;
        }
        // Keep load factor <= 0.625; cold-path grow only if initial capacity was exceeded
        if ((size_ + 1) * 8 > capacity_ * 5) [[unlikely]] {
            rehash(capacity_ * 2);
        }

        std::size_t idx = hashKey(key) & mask_;
        while (true) {
            const Key k = slots_[idx].key;
            if (k == EmptyKey) [[likely]] {
                slots_[idx].key = key;
                slots_[idx].value = value;
                ++size_;
                return true;
            }
            if (k == key) {
                return false;
            }
            idx = (idx + 1) & mask_;
        }
    }

    bool erase(Key key) noexcept {
        const std::size_t idx = findSlot(key);
        if (idx == kNpos) [[unlikely]] {
            return false;
        }
        eraseAt(idx);
        return true;
    }

    void eraseAt(std::size_t hole) noexcept {
        std::size_t scan = (hole + 1) & mask_;
        while (slots_[scan].key != EmptyKey) {
            const std::size_t natural = hashKey(slots_[scan].key) & mask_;
            const bool shouldShift = (scan > hole)
                ? (natural <= hole || natural > scan)
                : (natural <= hole && natural > scan);
            if (shouldShift) {
                slots_[hole] = slots_[scan];
                hole = scan;
            }
            scan = (scan + 1) & mask_;
        }
        slots_[hole].key = EmptyKey;
        slots_[hole].value = Value{};
        --size_;
    }

    void clear() noexcept {
        if (size_ == 0) return;
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots_[i].key = EmptyKey;
            slots_[i].value = Value{};
        }
        size_ = 0;
    }

private:
    [[nodiscard]] static constexpr std::size_t hashKey(Key key) noexcept {
        std::uint64_t x = static_cast<std::uint64_t>(key);
        x ^= x >> 32;
        x *= 0xd6e8feb86659fd93ULL;
        x ^= x >> 32;
        return static_cast<std::size_t>(x);
    }

    void rehash(std::size_t newCap) {
        const std::size_t cap = std::bit_ceil(newCap);
        const std::size_t newMask = cap - 1;
        PrefaultedBuffer<Slot> newSlots(cap);

        for (std::size_t i = 0; i < capacity_; ++i) {
            if (slots_[i].key != EmptyKey) {
                std::size_t idx = hashKey(slots_[i].key) & newMask;
                while (newSlots[idx].key != EmptyKey) {
                    idx = (idx + 1) & newMask;
                }
                newSlots[idx] = slots_[i];
            }
        }

        slots_ = std::move(newSlots);
        capacity_ = cap;
        mask_ = newMask;
    }

    PrefaultedBuffer<Slot> slots_;
    std::size_t capacity_{0};
    std::size_t mask_{0};
    std::size_t size_{0};
};

} // namespace orderbook
