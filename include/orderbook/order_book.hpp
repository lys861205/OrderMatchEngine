#pragma once

#include "orderbook/object_pool.hpp"
#include "orderbook/order.hpp"
#include "orderbook/types.hpp"

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <functional>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>

namespace orderbook {

template <typename T>
concept OrderBookListener = requires(
    T& listener,
    const TradeEvent& trade,
    const OrderAcceptedEvent& accepted,
    const OrderCancelledEvent& cancelled,
    const OrderModifiedEvent& modified) {
    { listener.onTrade(trade) };
    { listener.onOrderAccepted(accepted) };
    { listener.onOrderCancelled(cancelled) };
    { listener.onOrderModified(modified) };
};

/**
 * @brief Default event listener that buffers emitted events for inspection/testing.
 */
struct BufferedEventListener {
    std::vector<TradeEvent> trades;
    std::vector<OrderAcceptedEvent> accepted;
    std::vector<OrderCancelledEvent> cancelled;
    std::vector<OrderModifiedEvent> modified;

    void onTrade(const TradeEvent& e) { trades.push_back(e); }
    void onOrderAccepted(const OrderAcceptedEvent& e) { accepted.push_back(e); }
    void onOrderCancelled(const OrderCancelledEvent& e) { cancelled.push_back(e); }
    void onOrderModified(const OrderModifiedEvent& e) { modified.push_back(e); }

    void clear() noexcept {
        trades.clear();
        accepted.clear();
        cancelled.clear();
        modified.clear();
    }
};

struct NoOpListener {
    void onTrade(const TradeEvent&) noexcept {}
    void onOrderAccepted(const OrderAcceptedEvent&) noexcept {}
    void onOrderCancelled(const OrderCancelledEvent&) noexcept {}
    void onOrderModified(const OrderModifiedEvent&) noexcept {}
};

/**
 * @brief High-performance Limit Order Book following "How to Build a Fast Limit Order Book":
 *  - Price Priority: Ordered trees for Bids (desc) & Asks (asc) + cached best-price pointers O(1)
 *  - Time Priority: Intrusive doubly-linked list FIFO queue per price level
 *  - Instant Cancel: HashMap<OrderId, Order*> + intrusive unlink for strict O(1) cancellation
 *  - Zero Hot-Path Heap Allocation: Pre-allocated chunked ObjectPools for Order & Limit nodes
 */
class OrderBook {
public:
    explicit OrderBook(std::size_t initialOrderCapacity = 65536,
                       std::size_t initialLimitCapacity = 4096)
        : orderPool_(initialOrderCapacity, initialOrderCapacity),
          limitPool_(initialLimitCapacity, initialLimitCapacity) {
        orderMap_.reserve(initialOrderCapacity);
        bidLimitMap_.reserve(initialLimitCapacity);
        askLimitMap_.reserve(initialLimitCapacity);
    }

    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;

    template <OrderBookListener Listener>
    void submitOrder(const OrderRequest& req, Listener& listener) {
        const SequenceId seq = ++sequence_;

        if (req.qty == 0 || req.orderId == 0 ||
            (req.type == OrderType::Limit && req.price == 0) ||
            (req.type == OrderType::Market && req.tif == TimeInForce::PostOnly) ||
            orderMap_.contains(req.orderId)) [[unlikely]] {
            listener.onOrderCancelled(OrderCancelledEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .remainingQty = req.qty,
                .reason = CancelReason::InvalidOrder
            });
            return;
        }

        if (req.tif == TimeInForce::PostOnly && wouldCross(req.side, req.price)) {
            listener.onOrderCancelled(OrderCancelledEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .remainingQty = req.qty,
                .reason = CancelReason::PostOnlyWouldCross
            });
            return;
        }

        if (req.tif == TimeInForce::FOK && !canFillCompletely(req)) {
            listener.onOrderCancelled(OrderCancelledEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .remainingQty = req.qty,
                .reason = CancelReason::FillOrKillNotFilled
            });
            return;
        }

        listener.onOrderAccepted(OrderAcceptedEvent{
            .sequence = seq,
            .orderId = req.orderId,
            .side = req.side,
            .type = req.type,
            .price = req.price,
            .qty = req.qty
        });

        Quantity remainingQty = req.qty;
        if (req.tif != TimeInForce::PostOnly) {
            if (req.side == Side::Buy) {
                remainingQty = matchBuy(req, seq, listener);
            } else {
                remainingQty = matchSell(req, seq, listener);
            }
        }

        if (remainingQty > 0) {
            if (req.type == OrderType::Limit &&
                (req.tif == TimeInForce::GTC || req.tif == TimeInForce::PostOnly)) [[likely]] {
                restOrder(req, remainingQty, seq);
            } else {
                // Market and IOC orders never rest on the book; cancel any unfilled remainder.
                const CancelReason reason = (req.type == OrderType::Market)
                    ? CancelReason::MarketNoLiquidity
                    : CancelReason::ImmediateOrCancel;
                listener.onOrderCancelled(OrderCancelledEvent{
                    .sequence = seq,
                    .orderId = req.orderId,
                    .remainingQty = remainingQty,
                    .reason = reason
                });
            }
        }
    }

    template <OrderBookListener Listener>
    bool cancelOrder(OrderId orderId, Listener& listener) {
        auto it = orderMap_.find(orderId);
        if (it == orderMap_.end()) [[unlikely]] {
            return false;
        }

        const SequenceId seq = ++sequence_;
        Order* order = it->second;
        const Quantity remainingQty = order->qty;
        Limit* limit = order->parentLimit;

        limit->remove(order);
        orderMap_.erase(it);
        orderPool_.deallocate(order);

        if (limit->empty()) {
            removeEmptyLimit(limit);
        }

        listener.onOrderCancelled(OrderCancelledEvent{
            .sequence = seq,
            .orderId = orderId,
            .remainingQty = remainingQty,
            .reason = CancelReason::UserRequested
        });
        return true;
    }

    template <OrderBookListener Listener>
    bool modifyOrder(const ModifyOrderRequest& req, Listener& listener) {
        auto it = orderMap_.find(req.orderId);
        if (it == orderMap_.end()) [[unlikely]] {
            return false;
        }

        Order* order = it->second;
        if (req.accountId != order->accountId || req.newPrice == 0) [[unlikely]] {
            return false;
        }

        if (req.newQty == 0) {
            return cancelOrder(req.orderId, listener);
        }

        const Price oldPrice = order->price;
        const Quantity oldQty = order->qty;

        if (req.newPrice == oldPrice && req.newQty == oldQty) {
            return true; // Idempotent no-op
        }

        // Branch A: Same price, quantity decreased -> O(1) in-place update, preserves queue position
        if (req.newPrice == oldPrice && req.newQty < oldQty) {
            const SequenceId seq = ++sequence_;
            order->qty = req.newQty;
            order->parentLimit->totalVolume -= (oldQty - req.newQty);
            listener.onOrderModified(OrderModifiedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .oldPrice = oldPrice,
                .newPrice = req.newPrice,
                .oldQty = oldQty,
                .newQty = req.newQty
            });
            return true;
        }

        // Branch B: Same price, quantity increased -> O(1) move to tail of same Limit, loses queue position
        if (req.newPrice == oldPrice && req.newQty > oldQty) {
            const SequenceId seq = ++sequence_;
            Limit* limit = order->parentLimit;
            limit->moveToTail(order);
            order->qty = req.newQty;
            limit->totalVolume += (req.newQty - oldQty);
            listener.onOrderModified(OrderModifiedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .oldPrice = oldPrice,
                .newPrice = req.newPrice,
                .oldQty = oldQty,
                .newQty = req.newQty
            });
            return true;
        }

        // Branch C: Price changed -> atomic cancel-old + submit-new (loses queue position, may match)
        const SequenceId cancelSeq = ++sequence_;
        const Side side = order->side;
        const TimeInForce tif = order->tif;
        Limit* oldLimit = order->parentLimit;

        oldLimit->remove(order);
        orderMap_.erase(it);
        orderPool_.deallocate(order);
        if (oldLimit->empty()) {
            removeEmptyLimit(oldLimit);
        }

        listener.onOrderCancelled(OrderCancelledEvent{
            .sequence = cancelSeq,
            .orderId = req.orderId,
            .remainingQty = oldQty,
            .reason = CancelReason::OrderReplaced
        });

        submitOrder(OrderRequest{
            .orderId = req.orderId,
            .accountId = req.accountId,
            .side = side,
            .type = OrderType::Limit,
            .price = req.newPrice,
            .qty = req.newQty,
            .tif = tif
        }, listener);

        return true;
    }

    [[nodiscard]] std::optional<Price> bestBid() const noexcept {
        if (highestBuy_ == nullptr) return std::nullopt;
        return highestBuy_->limitPrice;
    }

    [[nodiscard]] std::optional<Price> bestAsk() const noexcept {
        if (lowestSell_ == nullptr) return std::nullopt;
        return lowestSell_->limitPrice;
    }

    [[nodiscard]] Quantity bestBidVolume() const noexcept {
        return highestBuy_ != nullptr ? highestBuy_->totalVolume : 0;
    }

    [[nodiscard]] Quantity bestAskVolume() const noexcept {
        return lowestSell_ != nullptr ? lowestSell_->totalVolume : 0;
    }

    [[nodiscard]] std::size_t activeOrderCount() const noexcept { return orderMap_.size(); }
    [[nodiscard]] std::size_t bidLevelCount() const noexcept { return buyTree_.size(); }
    [[nodiscard]] std::size_t askLevelCount() const noexcept { return sellTree_.size(); }
    [[nodiscard]] SequenceId currentSequence() const noexcept { return sequence_; }

    [[nodiscard]] L2Snapshot getL2Depth(std::size_t maxLevels = 10) const {
        L2Snapshot snap;
        snap.bids.reserve(std::min(maxLevels, buyTree_.size()));
        snap.asks.reserve(std::min(maxLevels, sellTree_.size()));

        std::size_t count = 0;
        for (const auto& [price, limit] : buyTree_) {
            if (count++ >= maxLevels) break;
            snap.bids.push_back(PriceLevelSnapshot{
                .price = price,
                .totalVolume = limit->totalVolume,
                .orderCount = limit->orderCount
            });
        }

        count = 0;
        for (const auto& [price, limit] : sellTree_) {
            if (count++ >= maxLevels) break;
            snap.asks.push_back(PriceLevelSnapshot{
                .price = price,
                .totalVolume = limit->totalVolume,
                .orderCount = limit->orderCount
            });
        }
        return snap;
    }

private:
    template <OrderBookListener Listener>
    Quantity matchBuy(const OrderRequest& req, SequenceId seq, Listener& listener) {
        Quantity remaining = req.qty;

        while (remaining > 0 && lowestSell_ != nullptr) {
            if (req.type == OrderType::Limit && req.price < lowestSell_->limitPrice) {
                break;
            }

            Limit* askLevel = lowestSell_;
            while (remaining > 0 && askLevel->headOrder != nullptr) {
                Order* maker = askLevel->headOrder;
                const Quantity tradeQty = std::min(remaining, maker->qty);

                remaining -= tradeQty;
                maker->qty -= tradeQty;
                askLevel->totalVolume -= tradeQty;

                listener.onTrade(TradeEvent{
                    .sequence = seq,
                    .makerOrderId = maker->orderId,
                    .takerOrderId = req.orderId,
                    .makerAccountId = maker->accountId,
                    .takerAccountId = req.accountId,
                    .takerSide = Side::Buy,
                    .price = maker->price,
                    .qty = tradeQty,
                    .makerRemainingQty = maker->qty,
                    .takerRemainingQty = remaining
                });

                if (maker->qty == 0) {
                    // Unlink head order in O(1)
                    askLevel->headOrder = maker->next;
                    if (askLevel->headOrder != nullptr) {
                        askLevel->headOrder->prev = nullptr;
                    } else {
                        askLevel->tailOrder = nullptr;
                    }
                    --askLevel->orderCount;
                    orderMap_.erase(maker->orderId);
                    orderPool_.deallocate(maker);
                }
            }

            if (askLevel->empty()) {
                removeEmptyLimit(askLevel);
            }
        }

        return remaining;
    }

    template <OrderBookListener Listener>
    Quantity matchSell(const OrderRequest& req, SequenceId seq, Listener& listener) {
        Quantity remaining = req.qty;

        while (remaining > 0 && highestBuy_ != nullptr) {
            if (req.type == OrderType::Limit && req.price > highestBuy_->limitPrice) {
                break;
            }

            Limit* bidLevel = highestBuy_;
            while (remaining > 0 && bidLevel->headOrder != nullptr) {
                Order* maker = bidLevel->headOrder;
                const Quantity tradeQty = std::min(remaining, maker->qty);

                remaining -= tradeQty;
                maker->qty -= tradeQty;
                bidLevel->totalVolume -= tradeQty;

                listener.onTrade(TradeEvent{
                    .sequence = seq,
                    .makerOrderId = maker->orderId,
                    .takerOrderId = req.orderId,
                    .makerAccountId = maker->accountId,
                    .takerAccountId = req.accountId,
                    .takerSide = Side::Sell,
                    .price = maker->price,
                    .qty = tradeQty,
                    .makerRemainingQty = maker->qty,
                    .takerRemainingQty = remaining
                });

                if (maker->qty == 0) {
                    bidLevel->headOrder = maker->next;
                    if (bidLevel->headOrder != nullptr) {
                        bidLevel->headOrder->prev = nullptr;
                    } else {
                        bidLevel->tailOrder = nullptr;
                    }
                    --bidLevel->orderCount;
                    orderMap_.erase(maker->orderId);
                    orderPool_.deallocate(maker);
                }
            }

            if (bidLevel->empty()) {
                removeEmptyLimit(bidLevel);
            }
        }

        return remaining;
    }

    void restOrder(const OrderRequest& req, Quantity remainingQty, SequenceId seq) {
        Order* order = orderPool_.allocate();
        order->orderId = req.orderId;
        order->accountId = req.accountId;
        order->price = req.price;
        order->qty = remainingQty;
        order->sequence = seq;
        order->side = req.side;
        order->type = req.type;
        order->tif = req.tif;
        order->prev = nullptr;
        order->next = nullptr;
        order->parentLimit = nullptr;

        Limit* limit = getOrCreateLimit(req.side, req.price);
        limit->pushBack(order);
        orderMap_.emplace(order->orderId, order);
    }

    Limit* getOrCreateLimit(Side side, Price price) {
        if (side == Side::Buy) {
            auto it = bidLimitMap_.find(price);
            if (it != bidLimitMap_.end()) [[likely]] {
                return it->second;
            }
            Limit* limit = limitPool_.allocate();
            limit->limitPrice = price;
            limit->totalVolume = 0;
            limit->headOrder = nullptr;
            limit->tailOrder = nullptr;
            limit->orderCount = 0;
            limit->side = Side::Buy;

            buyTree_.emplace(price, limit);
            bidLimitMap_.emplace(price, limit);
            if (highestBuy_ == nullptr || price > highestBuy_->limitPrice) {
                highestBuy_ = limit;
            }
            return limit;
        } else {
            auto it = askLimitMap_.find(price);
            if (it != askLimitMap_.end()) [[likely]] {
                return it->second;
            }
            Limit* limit = limitPool_.allocate();
            limit->limitPrice = price;
            limit->totalVolume = 0;
            limit->headOrder = nullptr;
            limit->tailOrder = nullptr;
            limit->orderCount = 0;
            limit->side = Side::Sell;

            sellTree_.emplace(price, limit);
            askLimitMap_.emplace(price, limit);
            if (lowestSell_ == nullptr || price < lowestSell_->limitPrice) {
                lowestSell_ = limit;
            }
            return limit;
        }
    }

    void removeEmptyLimit(Limit* limit) {
        const Price price = limit->limitPrice;
        if (limit->side == Side::Buy) {
            bidLimitMap_.erase(price);
            buyTree_.erase(price);
            if (highestBuy_ == limit) {
                highestBuy_ = buyTree_.empty() ? nullptr : buyTree_.begin()->second;
            }
        } else {
            askLimitMap_.erase(price);
            sellTree_.erase(price);
            if (lowestSell_ == limit) {
                lowestSell_ = sellTree_.empty() ? nullptr : sellTree_.begin()->second;
            }
        }
        limitPool_.deallocate(limit);
    }

    [[nodiscard]] bool wouldCross(Side side, Price price) const noexcept {
        if (side == Side::Buy) {
            return lowestSell_ != nullptr && price >= lowestSell_->limitPrice;
        }
        return highestBuy_ != nullptr && price <= highestBuy_->limitPrice;
    }

    [[nodiscard]] bool canFillCompletely(const OrderRequest& req) const noexcept {
        Quantity available = 0;
        if (req.side == Side::Buy) {
            for (const auto& [price, limit] : sellTree_) {
                if (req.type == OrderType::Limit && price > req.price) {
                    break;
                }
                available += limit->totalVolume;
                if (available >= req.qty) {
                    return true;
                }
            }
        } else {
            for (const auto& [price, limit] : buyTree_) {
                if (req.type == OrderType::Limit && price < req.price) {
                    break;
                }
                available += limit->totalVolume;
                if (available >= req.qty) {
                    return true;
                }
            }
        }
        return false;
    }

    ObjectPool<Order> orderPool_;
    ObjectPool<Limit> limitPool_;

    // Tier 1: Price Priority (ordered trees + cached best pointers + O(1) price-level lookup)
    std::map<Price, Limit*, std::greater<Price>> buyTree_;
    std::map<Price, Limit*, std::less<Price>> sellTree_;
    std::unordered_map<Price, Limit*> bidLimitMap_;
    std::unordered_map<Price, Limit*> askLimitMap_;
    Limit* highestBuy_{nullptr};
    Limit* lowestSell_{nullptr};

    // Tier 3: O(1) Order Lookup by OrderId
    std::unordered_map<OrderId, Order*> orderMap_;

    SequenceId sequence_{0};
};

} // namespace orderbook
