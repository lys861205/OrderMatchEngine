#pragma once

#include "common/memory_prefault.hpp"
#include "orderbook/flat_hash_map.hpp"
#include "orderbook/order.hpp"

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>

namespace orderbook {

/**
 * @brief O(1) Price-Priority Ladder combining:
 *  1. Direct-indexed Flat Tick Array (`slots[tickOffset]`) for zero-hash O(1) price lookup
 *  2. 3-Level 64-bit Hierarchical Bitset (`16 * 64 * 64 = 65,536` ticks, ~8 KB in L1 cache)
 *     using hardware bit-scan (`std::countr_zero` / `std::countl_zero`) for O(1) neighbor discovery
 *  3. Intrusive sorted doubly-linked list on `Limit` for 1-instruction BBO access & level sweep
 *  4. Pre-allocated `FlatHashMap` fallback for out-of-band outlier prices
 */
template <bool IsBid>
class PriceSideLadder {
public:
    static constexpr std::size_t kL0Bits = 16;
    static constexpr std::size_t kL1Words = 16;
    static constexpr std::size_t kL2Words = 1024;
    static constexpr std::size_t kBandTicks = kL2Words * 64; // 65,536 ticks
    static constexpr std::size_t kNpos = ~static_cast<std::size_t>(0);

    explicit PriceSideLadder(std::size_t outlierCapacity = 256)
        : slabBuf_(1),
          slab_(slabBuf_.data()),
          outlierMap_(outlierCapacity) {}

    PriceSideLadder(const PriceSideLadder&) = delete;
    PriceSideLadder& operator=(const PriceSideLadder&) = delete;

    void warmTlb() const noexcept {
        slabBuf_.warmTlb();
        outlierMap_.warmTlb();
    }

    void configureBand(Price basePrice, Price tickSize) noexcept {
        tickSize_ = tickSize > 0 ? tickSize : 1;
        if (basePrice > 0) {
            basePrice_ = basePrice;
            anchored_ = true;
        }
    }

    [[nodiscard]] bool isAnchored() const noexcept { return anchored_; }
    [[nodiscard]] Price basePrice() const noexcept { return basePrice_; }
    [[nodiscard]] Price tickSize() const noexcept { return tickSize_; }

    [[nodiscard]] Limit* best() const noexcept { return best_; }
    [[nodiscard]] Limit* worst() const noexcept { return worst_; }
    [[nodiscard]] std::size_t size() const noexcept { return levelCount_; }
    [[nodiscard]] bool empty() const noexcept { return levelCount_ == 0; }

    [[nodiscard]] Limit* find(Price price) const noexcept {
        std::size_t idx = 0;
        if (tryToTickIndex(price, idx)) [[likely]] {
            return slab_->slots[idx];
        }
        if (outlierMap_.empty()) [[likely]] {
            return nullptr;
        }
        return outlierMap_.findVal(price);
    }

    void insert(Limit* limit) {
        const Price price = limit->limitPrice;
        std::size_t idx = 0;

        if (tryToTickIndex(price, idx)) [[likely]] {
            limit->inBand = true;
            if constexpr (IsBid) {
                // Bids: descending (higher tick index = better price)
                const std::size_t betterIdx = nextSetBit(idx);
                if (betterIdx != kNpos) {
                    spliceAfter(slab_->slots[betterIdx], limit);
                } else {
                    const std::size_t worseIdx = prevSetBit(idx);
                    if (worseIdx != kNpos) {
                        spliceBefore(slab_->slots[worseIdx], limit);
                    } else {
                        insertByLinearSearch(limit);
                    }
                }
            } else {
                // Asks: ascending (lower tick index = better price)
                const std::size_t betterIdx = prevSetBit(idx);
                if (betterIdx != kNpos) {
                    spliceAfter(slab_->slots[betterIdx], limit);
                } else {
                    const std::size_t worseIdx = nextSetBit(idx);
                    if (worseIdx != kNpos) {
                        spliceBefore(slab_->slots[worseIdx], limit);
                    } else {
                        insertByLinearSearch(limit);
                    }
                }
            }
            slab_->slots[idx] = limit;
            setBit(idx);
            ++levelCount_;
            return;
        }

        limit->inBand = false;
        outlierMap_.emplace(price, limit);
        insertByLinearSearch(limit);
        ++levelCount_;
    }

    void remove(Limit* limit) noexcept {
        if (limit->prevLevel != nullptr) {
            limit->prevLevel->nextLevel = limit->nextLevel;
        } else {
            best_ = limit->nextLevel;
        }
        if (limit->nextLevel != nullptr) {
            limit->nextLevel->prevLevel = limit->prevLevel;
        } else {
            worst_ = limit->prevLevel;
        }
        limit->prevLevel = nullptr;
        limit->nextLevel = nullptr;

        if (limit->inBand) [[likely]] {
            const Price diff = limit->limitPrice - basePrice_;
            const std::size_t idx = (tickSize_ == 1)
                ? static_cast<std::size_t>(diff)
                : static_cast<std::size_t>(diff / tickSize_);
            slab_->slots[idx] = nullptr;
            clearBit(idx);
            limit->inBand = false;
        } else {
            outlierMap_.erase(limit->limitPrice);
        }
        --levelCount_;
    }

private:
    struct alignas(64) Slab {
        std::uint64_t l0{0};
        std::array<std::uint64_t, kL1Words> l1{};
        std::array<std::uint64_t, kL2Words> l2{};
        std::array<Limit*, kBandTicks> slots{};
    };

    [[nodiscard]] bool tryToTickIndex(Price price, std::size_t& idxOut) const noexcept {
        if (!anchored_ || price < basePrice_) [[unlikely]] {
            return false;
        }
        const Price diff = price - basePrice_;
        if (tickSize_ == 1) [[likely]] {
            if (diff < kBandTicks) [[likely]] {
                idxOut = static_cast<std::size_t>(diff);
                return true;
            }
            return false;
        }
        if ((diff % tickSize_) != 0) [[unlikely]] {
            return false;
        }
        const Price idx = diff / tickSize_;
        if (idx < kBandTicks) [[likely]] {
            idxOut = static_cast<std::size_t>(idx);
            return true;
        }
        return false;
    }

    void setBit(std::size_t idx) noexcept {
        const std::size_t i2 = idx >> 6;
        const std::size_t b2 = idx & 63U;
        const std::size_t i1 = idx >> 12;
        const std::size_t b1 = i2 & 63U;

        slab_->l2[i2] |= (1ULL << b2);
        slab_->l1[i1] |= (1ULL << b1);
        slab_->l0     |= (1ULL << i1);
    }

    void clearBit(std::size_t idx) noexcept {
        const std::size_t i2 = idx >> 6;
        const std::size_t b2 = idx & 63U;
        const std::size_t i1 = idx >> 12;
        const std::size_t b1 = i2 & 63U;

        const std::uint64_t w2 = (slab_->l2[i2] &= ~(1ULL << b2));
        if (w2 == 0) {
            const std::uint64_t w1 = (slab_->l1[i1] &= ~(1ULL << b1));
            if (w1 == 0) {
                slab_->l0 &= ~(1ULL << i1);
            }
        }
    }

    [[nodiscard]] std::size_t nextSetBit(std::size_t idx) const noexcept {
        const std::size_t i2 = idx >> 6;
        const std::size_t b2 = idx & 63U;
        if (b2 < 63U) {
            const std::uint64_t rem2 = slab_->l2[i2] & ((~0ULL) << (b2 + 1U));
            if (rem2 != 0) {
                return (i2 << 6) + static_cast<std::size_t>(std::countr_zero(rem2));
            }
        }

        const std::size_t i1 = idx >> 12;
        const std::size_t b1 = i2 & 63U;
        if (b1 < 63U) {
            const std::uint64_t rem1 = slab_->l1[i1] & ((~0ULL) << (b1 + 1U));
            if (rem1 != 0) {
                const std::size_t nextB1 = static_cast<std::size_t>(std::countr_zero(rem1));
                const std::size_t nextI2 = (i1 << 6) + nextB1;
                return (nextI2 << 6) + static_cast<std::size_t>(std::countr_zero(slab_->l2[nextI2]));
            }
        }

        const std::uint64_t rem0 = slab_->l0 & ((~0ULL) << (i1 + 1U));
        if (rem0 == 0) {
            return kNpos;
        }
        const std::size_t nextI1 = static_cast<std::size_t>(std::countr_zero(rem0));
        const std::size_t nextB1 = static_cast<std::size_t>(std::countr_zero(slab_->l1[nextI1]));
        const std::size_t nextI2 = (nextI1 << 6) + nextB1;
        return (nextI2 << 6) + static_cast<std::size_t>(std::countr_zero(slab_->l2[nextI2]));
    }

    [[nodiscard]] std::size_t prevSetBit(std::size_t idx) const noexcept {
        const std::size_t i2 = idx >> 6;
        const std::size_t b2 = idx & 63U;
        if (b2 > 0) {
            const std::uint64_t rem2 = slab_->l2[i2] & ((1ULL << b2) - 1ULL);
            if (rem2 != 0) {
                return (i2 << 6) + (63U - static_cast<std::size_t>(std::countl_zero(rem2)));
            }
        }

        const std::size_t i1 = idx >> 12;
        const std::size_t b1 = i2 & 63U;
        if (b1 > 0) {
            const std::uint64_t rem1 = slab_->l1[i1] & ((1ULL << b1) - 1ULL);
            if (rem1 != 0) {
                const std::size_t prevB1 = 63U - static_cast<std::size_t>(std::countl_zero(rem1));
                const std::size_t prevI2 = (i1 << 6) + prevB1;
                return (prevI2 << 6) + (63U - static_cast<std::size_t>(std::countl_zero(slab_->l2[prevI2])));
            }
        }

        if (i1 > 0) {
            const std::uint64_t rem0 = slab_->l0 & ((1ULL << i1) - 1ULL);
            if (rem0 != 0) {
                const std::size_t prevI1 = 63U - static_cast<std::size_t>(std::countl_zero(rem0));
                const std::size_t prevB1 = 63U - static_cast<std::size_t>(std::countl_zero(slab_->l1[prevI1]));
                const std::size_t prevI2 = (prevI1 << 6) + prevB1;
                return (prevI2 << 6) + (63U - static_cast<std::size_t>(std::countl_zero(slab_->l2[prevI2])));
            }
        }

        return kNpos;
    }

    void spliceAfter(Limit* anchor, Limit* node) noexcept {
        node->prevLevel = anchor;
        node->nextLevel = anchor->nextLevel;
        if (anchor->nextLevel != nullptr) {
            anchor->nextLevel->prevLevel = node;
        } else {
            worst_ = node;
        }
        anchor->nextLevel = node;
    }

    void spliceBefore(Limit* anchor, Limit* node) noexcept {
        node->nextLevel = anchor;
        node->prevLevel = anchor->prevLevel;
        if (anchor->prevLevel != nullptr) {
            anchor->prevLevel->nextLevel = node;
        } else {
            best_ = node;
        }
        anchor->prevLevel = node;
    }

    void insertByLinearSearch(Limit* node) noexcept {
        if (best_ == nullptr) {
            node->prevLevel = nullptr;
            node->nextLevel = nullptr;
            best_ = worst_ = node;
            return;
        }

        auto isBetter = [](Price a, Price b) constexpr noexcept {
            if constexpr (IsBid) return a > b;
            else return a < b;
        };

        if (isBetter(node->limitPrice, best_->limitPrice)) {
            spliceBefore(best_, node);
            return;
        }
        if (!isBetter(node->limitPrice, worst_->limitPrice)) {
            spliceAfter(worst_, node);
            return;
        }

        Limit* cur = best_->nextLevel;
        while (cur != nullptr && !isBetter(node->limitPrice, cur->limitPrice)) {
            cur = cur->nextLevel;
        }
        spliceBefore(cur, node);
    }

    PrefaultedBuffer<Slab> slabBuf_;
    Slab* slab_{nullptr};
    FlatHashMap<Price, Limit*> outlierMap_;
    Limit* best_{nullptr};
    Limit* worst_{nullptr};
    std::size_t levelCount_{0};
    Price basePrice_{0};
    Price tickSize_{1};
    bool anchored_{false};
};

} // namespace orderbook
