#pragma once

#include "common/ring_buffer.hpp"
#include "common/types.hpp"

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace orderbook {

enum class EventType : std::uint8_t {
    OrderAccepted = 0,
    Trade = 1,
    OrderCancelled = 2,
    OrderModified = 3,
    OrderRejected = 4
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
        OrderRejectedEvent rejected;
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
    explicit OrderBookEvent(const OrderRejectedEvent& e) noexcept
        : type(EventType::OrderRejected), rejected(e) {}
};

static_assert(std::is_trivially_copyable_v<OrderBookEvent>,
              "OrderBookEvent must be trivially copyable for lock-free ring buffer");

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

    void onOrderRejected(const OrderRejectedEvent& e) noexcept {
        ring_.push(OrderBookEvent{e});
    }

private:
    SpscRingBuffer<OrderBookEvent, Capacity>& ring_;
};

} // namespace orderbook
