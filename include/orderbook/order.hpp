#pragma once

#include "orderbook/types.hpp"

namespace orderbook {

struct Limit;

/**
 * @brief Cache-line aligned Order node with intrusive doubly-linked list pointers.
 *
 * Fits cleanly in a 64-byte CPU cache line (or 128-byte pair) to minimize cache misses
 * during FIFO queue traversal and O(1) cancellation.
 */
struct alignas(64) Order {
    OrderId orderId{0};
    AccountId accountId{0};
    Price price{0};
    Quantity qty{0};
    SequenceId sequence{0};
    Order* prev{nullptr};
    Order* next{nullptr};
    Limit* parentLimit{nullptr};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    TimeInForce tif{TimeInForce::GTC};
};

/**
 * @brief Price level (Limit) holding a FIFO intrusive doubly-linked list of resting orders.
 */
struct alignas(64) Limit {
    Price limitPrice{0};
    Quantity totalVolume{0};
    Order* headOrder{nullptr};
    Order* tailOrder{nullptr};
    std::uint32_t orderCount{0};
    Side side{Side::Buy};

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
        // Detach from current position
        if (order->prev != nullptr) {
            order->prev->next = order->next;
        } else {
            headOrder = order->next;
        }
        if (order->next != nullptr) {
            order->next->prev = order->prev;
        }
        // Append at tail
        order->prev = tailOrder;
        order->next = nullptr;
        tailOrder->next = order;
        tailOrder = order;
    }

    [[nodiscard]] bool empty() const noexcept {
        return orderCount == 0;
    }
};

} // namespace orderbook
