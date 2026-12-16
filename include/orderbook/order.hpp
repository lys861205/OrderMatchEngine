#pragma once

#include "orderbook/types.hpp"

namespace orderbook {

struct Limit;

/**
 * @brief Single-cache-line (64-byte) Order node with intrusive doubly-linked list pointers.
 *
 * `price` is stored once on `parentLimit->limitPrice` rather than duplicated per order,
 * compressing `Order` from 128 bytes (2 cache lines) into an exact 64-byte CPU cache line.
 */
struct alignas(64) Order {
    OrderId orderId{0};
    AccountId accountId{0};
    Quantity qty{0};
    SequenceId sequence{0};
    Order* prev{nullptr};
    Order* next{nullptr};
    Limit* parentLimit{nullptr};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    TimeInForce tif{TimeInForce::GTC};
    StpMode stp{StpMode::None};
    std::uint32_t reserved_{0};

    [[nodiscard]] Price price() const noexcept;
};

static_assert(sizeof(Order) == 64, "Order must fit in a single 64-byte CPU cache line");

/**
 * @brief Single-cache-line (64-byte) Price Level (Limit) holding:
 *  - Intrusive FIFO doubly-linked list of resting `Order`s (`headOrder` / `tailOrder`)
 *  - Intrusive price-sorted doubly-linked list of active `Limit`s (`prevLevel` / `nextLevel`)
 */
struct alignas(64) Limit {
    Price limitPrice{0};
    Quantity totalVolume{0};
    Order* headOrder{nullptr};
    Order* tailOrder{nullptr};
    Limit* prevLevel{nullptr}; // Better price level (higher bid / lower ask)
    Limit* nextLevel{nullptr}; // Worse price level (lower bid / higher ask)
    std::uint32_t orderCount{0};
    Side side{Side::Buy};
    bool inBand{false};
    std::uint16_t reserved_{0};
    std::uint64_t reserved2_{0};

    void pushBack(Order* order) noexcept {
        order->parentLimit = this;
        order->prev = tailOrder;
        order->next = nullptr;
        if (tailOrder != nullptr) [[likely]] {
            tailOrder->next = order;
        } else {
            headOrder = order;
        }
        tailOrder = order;
        totalVolume += order->qty;
        ++orderCount;
    }

    void remove(Order* order) noexcept {
        if (order->prev != nullptr) {
            order->prev->next = order->next;
        } else {
            headOrder = order->next;
        }
        if (order->next != nullptr) {
            order->next->prev = order->prev;
        } else {
            tailOrder = order->prev;
        }
        order->prev = nullptr;
        order->next = nullptr;
        order->parentLimit = nullptr;
        totalVolume -= order->qty;
        --orderCount;
    }

    void moveToTail(Order* order) noexcept {
        if (order == tailOrder || orderCount <= 1) {
            return;
        }
        if (order->prev != nullptr) {
            order->prev->next = order->next;
        } else {
            headOrder = order->next;
        }
        if (order->next != nullptr) {
            order->next->prev = order->prev;
        }
        order->prev = tailOrder;
        order->next = nullptr;
        tailOrder->next = order;
        tailOrder = order;
    }

    [[nodiscard]] bool empty() const noexcept {
        return orderCount == 0;
    }
};

static_assert(sizeof(Limit) == 64, "Limit must fit in a single 64-byte CPU cache line");

inline Price Order::price() const noexcept {
    return parentLimit != nullptr ? parentLimit->limitPrice : 0;
}

} // namespace orderbook
