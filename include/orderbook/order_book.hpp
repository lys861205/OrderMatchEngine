#pragma once

#include "orderbook/flat_hash_map.hpp"
#include "orderbook/object_pool.hpp"
#include "orderbook/order.hpp"
#include "orderbook/price_ladder.hpp"
#include "orderbook/types.hpp"

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <optional>
#include <vector>

namespace orderbook {

template <typename T>
concept OrderBookListener = requires(
    T& listener,
    const TradeEvent& trade,
    const OrderAcceptedEvent& accepted,
    const OrderCancelledEvent& cancelled,
    const OrderModifiedEvent& modified,
    const OrderRejectedEvent& rejected) {
    { listener.onTrade(trade) };
    { listener.onOrderAccepted(accepted) };
    { listener.onOrderCancelled(cancelled) };
    { listener.onOrderModified(modified) };
    { listener.onOrderRejected(rejected) };
};

/**
 * @brief Default event listener that buffers emitted events for inspection/testing.
 */
struct BufferedEventListener {
    std::vector<TradeEvent> trades;
    std::vector<OrderAcceptedEvent> accepted;
    std::vector<OrderCancelledEvent> cancelled;
    std::vector<OrderModifiedEvent> modified;
    std::vector<OrderRejectedEvent> rejected;

    void onTrade(const TradeEvent& e) { trades.push_back(e); }
    void onOrderAccepted(const OrderAcceptedEvent& e) { accepted.push_back(e); }
    void onOrderCancelled(const OrderCancelledEvent& e) { cancelled.push_back(e); }
    void onOrderModified(const OrderModifiedEvent& e) { modified.push_back(e); }
    void onOrderRejected(const OrderRejectedEvent& e) { rejected.push_back(e); }

    void clear() noexcept {
        trades.clear();
        accepted.clear();
        cancelled.clear();
        modified.clear();
        rejected.clear();
    }
};

struct NoOpListener {
    void onTrade(const TradeEvent&) noexcept {}
    void onOrderAccepted(const OrderAcceptedEvent&) noexcept {}
    void onOrderCancelled(const OrderCancelledEvent&) noexcept {}
    void onOrderModified(const OrderModifiedEvent&) noexcept {}
    void onOrderRejected(const OrderRejectedEvent&) noexcept {}
};

/**
 * @brief Ultra-low-latency Limit Order Book with zero hot-path heap allocations:
 *  - Price Priority: `PriceSideLadder` (64K-tick flat array + 3-level 64-bit hierarchical bitset
 *    + intrusive sorted `Limit` list) -> O(1) price lookup, O(1) neighbor insert, 1-cycle BBO access
 *  - Time Priority: Intrusive doubly-linked FIFO queue of 64-byte single-cache-line `Order` nodes
 *  - Instant Cancel: Pre-allocated open-addressing `FlatHashMap<OrderId, Order*>` with backward-shift erase
 *  - Trading Semantics: GTC/IOC/FOK/PostOnly, 3-branch Modify, Self-Trade Prevention (STP), Account Auth
 */
class OrderBook {
public:
    explicit OrderBook(std::size_t initialOrderCapacity = 65536,
                       std::size_t initialLimitCapacity = 4096,
                       PriceLadderConfig ladderCfg = {})
        : orderPool_(initialOrderCapacity, initialOrderCapacity),
          limitPool_(initialLimitCapacity, initialLimitCapacity),
          bids_(initialLimitCapacity > 256 ? 512 : 256),
          asks_(initialLimitCapacity > 256 ? 512 : 256),
          orderMap_(initialOrderCapacity),
          tickSize_(ladderCfg.tickSize > 0 ? ladderCfg.tickSize : 1),
          lowerLimit_(ladderCfg.lowerLimit),
          upperLimit_(ladderCfg.upperLimit) {
        const Price initialBase = ladderCfg.basePrice > 0 ? ladderCfg.basePrice : ladderCfg.lowerLimit;
        bids_.configureBand(initialBase, tickSize_);
        asks_.configureBand(initialBase, tickSize_);
        bandAnchored_ = (initialBase > 0);
    }

    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;

    template <OrderBookListener Listener>
    void submitOrder(const OrderRequest& req, Listener& listener) {
        const SequenceId seq = ++sequence_;

        RejectReason invalidReason = RejectReason::InvalidOrder;
        if (req.qty == 0 || req.orderId == 0 ||
            (req.type == OrderType::Market && req.tif == TimeInForce::PostOnly) ||
            (req.type == OrderType::Limit && !validateLimitPrice(req.price, invalidReason)) ||
            orderMap_.contains(req.orderId)) [[unlikely]] {
            listener.onOrderCancelled(OrderCancelledEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .remainingQty = req.qty,
                .reason = CancelReason::InvalidOrder
            });
            return;
        }

        if (req.type == OrderType::Limit) {
            ensureBandAnchored(req.price);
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
        bool stpCancelledAggressor = false;
        if (req.tif != TimeInForce::PostOnly) {
            if (req.side == Side::Buy) {
                remainingQty = matchBuy(req, seq, stpCancelledAggressor, listener);
            } else {
                remainingQty = matchSell(req, seq, stpCancelledAggressor, listener);
            }
        }

        if (stpCancelledAggressor) {
            listener.onOrderCancelled(OrderCancelledEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .remainingQty = remainingQty,
                .reason = CancelReason::SelfTradePrevention
            });
            return;
        }

        if (remainingQty > 0) {
            if (req.type == OrderType::Limit &&
                (req.tif == TimeInForce::GTC || req.tif == TimeInForce::PostOnly)) [[likely]] {
                restOrder(req, remainingQty, seq);
            } else {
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

    /**
     * @brief Cancel an active resting order with account ownership enforcement.
     *        Pass `expectedAccountId = 0` only for internal/administrative cancellation.
     */
    template <OrderBookListener Listener>
    bool cancelOrder(OrderId orderId, AccountId expectedAccountId, Listener& listener) {
        const std::size_t slot = orderMap_.findSlot(orderId);
        if (slot == FlatHashMap<OrderId, Order*>::kNpos) [[unlikely]] {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = orderId,
                .accountId = expectedAccountId,
                .op = RejectOp::Cancel,
                .reason = RejectReason::OrderNotFound
            });
            return false;
        }

        Order* order = orderMap_.valueAt(slot);
        if (expectedAccountId != 0 && order->accountId != expectedAccountId) [[unlikely]] {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = orderId,
                .accountId = expectedAccountId,
                .op = RejectOp::Cancel,
                .reason = RejectReason::UnauthorizedAccount
            });
            return false;
        }

        const SequenceId seq = ++sequence_;
        const Quantity remainingQty = order->qty;
        Limit* limit = order->parentLimit;

        limit->remove(order);
        orderMap_.eraseAt(slot);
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
    bool cancelOrder(OrderId orderId, Listener& listener) {
        return cancelOrder(orderId, 0, listener);
    }

    template <OrderBookListener Listener>
    bool modifyOrder(const ModifyOrderRequest& req, Listener& listener) {
        const std::size_t slot = orderMap_.findSlot(req.orderId);
        if (slot == FlatHashMap<OrderId, Order*>::kNpos) [[unlikely]] {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .accountId = req.accountId,
                .op = RejectOp::Modify,
                .reason = RejectReason::OrderNotFound
            });
            return false;
        }

        Order* order = orderMap_.valueAt(slot);
        if (req.accountId != order->accountId) [[unlikely]] {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .accountId = req.accountId,
                .op = RejectOp::Modify,
                .reason = RejectReason::UnauthorizedAccount
            });
            return false;
        }

        if (req.newQty == 0) {
            // Even when cancelling via newQty==0, require valid non-zero price or allow direct cancel if price valid
            RejectReason priceErr = RejectReason::InvalidPrice;
            if (!validateLimitPrice(req.newPrice, priceErr)) [[unlikely]] {
                const SequenceId seq = ++sequence_;
                listener.onOrderRejected(OrderRejectedEvent{
                    .sequence = seq,
                    .orderId = req.orderId,
                    .accountId = req.accountId,
                    .op = RejectOp::Modify,
                    .reason = priceErr
                });
                return false;
            }
            return cancelOrder(req.orderId, req.accountId, listener);
        }

        RejectReason priceErr = RejectReason::InvalidPrice;
        if (!validateLimitPrice(req.newPrice, priceErr)) [[unlikely]] {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .accountId = req.accountId,
                .op = RejectOp::Modify,
                .reason = priceErr
            });
            return false;
        }

        Limit* limit = order->parentLimit;
        const Price oldPrice = limit->limitPrice;
        const Quantity oldQty = order->qty;

        if (req.newPrice == oldPrice && req.newQty == oldQty) {
            return true; // Idempotent no-op
        }

        // Branch A: Same price, quantity decreased -> O(1) in-place update, preserves queue position
        if (req.newPrice == oldPrice && req.newQty < oldQty) {
            const SequenceId seq = ++sequence_;
            order->qty = req.newQty;
            limit->totalVolume -= (oldQty - req.newQty);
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

        // Branch C: Price changed
        // Guard PostOnly resting orders: reject atomically rather than deleting & double-cancelling
        if (order->tif == TimeInForce::PostOnly && wouldCross(order->side, req.newPrice)) {
            const SequenceId seq = ++sequence_;
            listener.onOrderRejected(OrderRejectedEvent{
                .sequence = seq,
                .orderId = req.orderId,
                .accountId = req.accountId,
                .op = RejectOp::Modify,
                .reason = RejectReason::PostOnlyWouldCross
            });
            return false;
        }

        const SequenceId cancelSeq = ++sequence_;
        const Side side = order->side;
        const TimeInForce tif = order->tif;
        const StpMode stp = order->stp;

        limit->remove(order);
        orderMap_.eraseAt(slot);
        orderPool_.deallocate(order);
        if (limit->empty()) {
            removeEmptyLimit(limit);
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
            .tif = tif,
            .stp = stp
        }, listener);

        return true;
    }

    [[nodiscard]] std::optional<Price> bestBid() const noexcept {
        const Limit* b = bids_.best();
        return b != nullptr ? std::optional<Price>(b->limitPrice) : std::nullopt;
    }

    [[nodiscard]] std::optional<Price> bestAsk() const noexcept {
        const Limit* a = asks_.best();
        return a != nullptr ? std::optional<Price>(a->limitPrice) : std::nullopt;
    }

    [[nodiscard]] Quantity bestBidVolume() const noexcept {
        const Limit* b = bids_.best();
        return b != nullptr ? b->totalVolume : 0;
    }

    [[nodiscard]] Quantity bestAskVolume() const noexcept {
        const Limit* a = asks_.best();
        return a != nullptr ? a->totalVolume : 0;
    }

    [[nodiscard]] std::size_t activeOrderCount() const noexcept { return orderMap_.size(); }
    [[nodiscard]] std::size_t bidLevelCount() const noexcept { return bids_.size(); }
    [[nodiscard]] std::size_t askLevelCount() const noexcept { return asks_.size(); }
    [[nodiscard]] SequenceId currentSequence() const noexcept { return sequence_; }
    [[nodiscard]] Price tickSize() const noexcept { return tickSize_; }

    /**
     * @brief Re-touch all pre-faulted backing pages (pools, price ladders, flat hash map)
     *        to warm dTLB entries on the pinned matching core before market open.
     */
    void warmMemory() const noexcept {
        orderPool_.warmTlb();
        limitPool_.warmTlb();
        bids_.warmTlb();
        asks_.warmTlb();
        orderMap_.warmTlb();
    }

    [[nodiscard]] L2Snapshot getL2Depth(std::size_t maxLevels = 10) const {
        L2Snapshot snap;
        snap.bids.reserve(std::min(maxLevels, bids_.size()));
        snap.asks.reserve(std::min(maxLevels, asks_.size()));

        std::size_t count = 0;
        for (const Limit* lvl = bids_.best(); lvl != nullptr && count < maxLevels; lvl = lvl->nextLevel, ++count) {
            snap.bids.push_back(PriceLevelSnapshot{
                .price = lvl->limitPrice,
                .totalVolume = lvl->totalVolume,
                .orderCount = lvl->orderCount
            });
        }

        count = 0;
        for (const Limit* lvl = asks_.best(); lvl != nullptr && count < maxLevels; lvl = lvl->nextLevel, ++count) {
            snap.asks.push_back(PriceLevelSnapshot{
                .price = lvl->limitPrice,
                .totalVolume = lvl->totalVolume,
                .orderCount = lvl->orderCount
            });
        }
        return snap;
    }

    [[nodiscard]] FullOrderBookSnapshot getAllOrders() const {
        FullOrderBookSnapshot snap;
        snap.bids.reserve(orderMap_.size());
        snap.asks.reserve(orderMap_.size());

        for (const Limit* lvl = bids_.best(); lvl != nullptr; lvl = lvl->nextLevel) {
            const Price p = lvl->limitPrice;
            for (const Order* o = lvl->headOrder; o != nullptr; o = o->next) {
                snap.bids.push_back(OrderSnapshot{
                    .orderId = o->orderId,
                    .accountId = o->accountId,
                    .side = Side::Buy,
                    .price = p,
                    .qty = o->qty,
                    .sequence = o->sequence
                });
            }
        }

        for (const Limit* lvl = asks_.best(); lvl != nullptr; lvl = lvl->nextLevel) {
            const Price p = lvl->limitPrice;
            for (const Order* o = lvl->headOrder; o != nullptr; o = o->next) {
                snap.asks.push_back(OrderSnapshot{
                    .orderId = o->orderId,
                    .accountId = o->accountId,
                    .side = Side::Sell,
                    .price = p,
                    .qty = o->qty,
                    .sequence = o->sequence
                });
            }
        }

        return snap;
    }

private:
    [[nodiscard]] bool validateLimitPrice(Price price, RejectReason& reasonOut) const noexcept {
        if (price == 0) [[unlikely]] {
            reasonOut = RejectReason::InvalidPrice;
            return false;
        }
        if (tickSize_ > 1 && (price % tickSize_) != 0) [[unlikely]] {
            reasonOut = RejectReason::InvalidTickSize;
            return false;
        }
        if ((lowerLimit_ > 0 && price < lowerLimit_) ||
            (upperLimit_ > 0 && price > upperLimit_)) [[unlikely]] {
            reasonOut = RejectReason::PriceOutOfLimitBand;
            return false;
        }
        return true;
    }

    void ensureBandAnchored(Price firstValidPrice) noexcept {
        if (bandAnchored_) [[likely]] {
            return;
        }
        const Price halfSpan = static_cast<Price>(PriceSideLadder<true>::kBandTicks / 2) * tickSize_;
        Price anchor = (firstValidPrice > halfSpan) ? (firstValidPrice - halfSpan) : tickSize_;
        if (tickSize_ > 1) {
            const Price rem = anchor % tickSize_;
            if (rem != 0) {
                anchor += (tickSize_ - rem);
            }
        }
        if (anchor == 0) {
            anchor = tickSize_;
        }
        bids_.configureBand(anchor, tickSize_);
        asks_.configureBand(anchor, tickSize_);
        bandAnchored_ = true;
    }

    template <OrderBookListener Listener>
    void unlinkAndCancelRestingStp(Limit* level, Order* maker, SequenceId seq, Listener& listener) {
        const OrderId makerId = maker->orderId;
        const Quantity cancelledQty = maker->qty;
        level->remove(maker);
        orderMap_.erase(makerId);
        orderPool_.deallocate(maker);
        listener.onOrderCancelled(OrderCancelledEvent{
            .sequence = seq,
            .orderId = makerId,
            .remainingQty = cancelledQty,
            .reason = CancelReason::SelfTradePrevention
        });
    }

    template <OrderBookListener Listener>
    Quantity matchBuy(const OrderRequest& req,
                      SequenceId seq,
                      bool& stpCancelledAggressor,
                      Listener& listener) {
        Quantity remaining = req.qty;
        const bool checkStp = (req.stp != StpMode::None && req.accountId != 0);

        while (remaining > 0) {
            Limit* askLevel = asks_.best();
            if (askLevel == nullptr) {
                break;
            }
            const Price levelPrice = askLevel->limitPrice;
            if (req.type == OrderType::Limit && req.price < levelPrice) {
                break;
            }

            while (remaining > 0 && askLevel->headOrder != nullptr) {
                Order* maker = askLevel->headOrder;

                if (checkStp && maker->accountId == req.accountId) [[unlikely]] {
                    if (req.stp == StpMode::CancelResting) {
                        unlinkAndCancelRestingStp(askLevel, maker, seq, listener);
                        continue;
                    }
                    if (req.stp == StpMode::CancelAggressor) {
                        stpCancelledAggressor = true;
                        return remaining;
                    }
                    // StpMode::CancelBoth
                    unlinkAndCancelRestingStp(askLevel, maker, seq, listener);
                    if (askLevel->empty()) {
                        removeEmptyLimit(askLevel);
                    }
                    stpCancelledAggressor = true;
                    return remaining;
                }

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
                    .price = levelPrice,
                    .qty = tradeQty,
                    .makerRemainingQty = maker->qty,
                    .takerRemainingQty = remaining
                });

                if (maker->qty == 0) {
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
    Quantity matchSell(const OrderRequest& req,
                       SequenceId seq,
                       bool& stpCancelledAggressor,
                       Listener& listener) {
        Quantity remaining = req.qty;
        const bool checkStp = (req.stp != StpMode::None && req.accountId != 0);

        while (remaining > 0) {
            Limit* bidLevel = bids_.best();
            if (bidLevel == nullptr) {
                break;
            }
            const Price levelPrice = bidLevel->limitPrice;
            if (req.type == OrderType::Limit && req.price > levelPrice) {
                break;
            }

            while (remaining > 0 && bidLevel->headOrder != nullptr) {
                Order* maker = bidLevel->headOrder;

                if (checkStp && maker->accountId == req.accountId) [[unlikely]] {
                    if (req.stp == StpMode::CancelResting) {
                        unlinkAndCancelRestingStp(bidLevel, maker, seq, listener);
                        continue;
                    }
                    if (req.stp == StpMode::CancelAggressor) {
                        stpCancelledAggressor = true;
                        return remaining;
                    }
                    // StpMode::CancelBoth
                    unlinkAndCancelRestingStp(bidLevel, maker, seq, listener);
                    if (bidLevel->empty()) {
                        removeEmptyLimit(bidLevel);
                    }
                    stpCancelledAggressor = true;
                    return remaining;
                }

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
                    .price = levelPrice,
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
        Order* order = orderPool_.allocate(Order{
            .orderId = req.orderId,
            .accountId = req.accountId,
            .qty = remainingQty,
            .sequence = seq,
            .prev = nullptr,
            .next = nullptr,
            .parentLimit = nullptr,
            .side = req.side,
            .type = req.type,
            .tif = req.tif,
            .stp = req.stp,
            .reserved_ = 0
        });

        Limit* limit = getOrCreateLimit(req.side, req.price);
        limit->pushBack(order);
        orderMap_.emplace(order->orderId, order);
    }

    Limit* getOrCreateLimit(Side side, Price price) {
        if (side == Side::Buy) {
            if (Limit* existing = bids_.find(price); existing != nullptr) [[likely]] {
                return existing;
            }
            Limit* limit = limitPool_.allocate(Limit{
                .limitPrice = price,
                .totalVolume = 0,
                .headOrder = nullptr,
                .tailOrder = nullptr,
                .prevLevel = nullptr,
                .nextLevel = nullptr,
                .orderCount = 0,
                .side = Side::Buy,
                .inBand = false,
                .reserved_ = 0,
                .reserved2_ = 0
            });
            bids_.insert(limit);
            return limit;
        } else {
            if (Limit* existing = asks_.find(price); existing != nullptr) [[likely]] {
                return existing;
            }
            Limit* limit = limitPool_.allocate(Limit{
                .limitPrice = price,
                .totalVolume = 0,
                .headOrder = nullptr,
                .tailOrder = nullptr,
                .prevLevel = nullptr,
                .nextLevel = nullptr,
                .orderCount = 0,
                .side = Side::Sell,
                .inBand = false,
                .reserved_ = 0,
                .reserved2_ = 0
            });
            asks_.insert(limit);
            return limit;
        }
    }

    void removeEmptyLimit(Limit* limit) noexcept {
        if (limit->side == Side::Buy) {
            bids_.remove(limit);
        } else {
            asks_.remove(limit);
        }
        limitPool_.deallocate(limit);
    }

    [[nodiscard]] bool wouldCross(Side side, Price price) const noexcept {
        if (side == Side::Buy) {
            const Limit* bestAskLvl = asks_.best();
            return bestAskLvl != nullptr && price >= bestAskLvl->limitPrice;
        }
        const Limit* bestBidLvl = bids_.best();
        return bestBidLvl != nullptr && price <= bestBidLvl->limitPrice;
    }

    [[nodiscard]] bool canFillCompletely(const OrderRequest& req) const noexcept {
        Quantity available = 0;
        const bool checkStp = (req.stp != StpMode::None && req.accountId != 0);

        auto scanLevels = [&](const Limit* head, auto priceStopPred) noexcept -> bool {
            for (const Limit* lvl = head; lvl != nullptr; lvl = lvl->nextLevel) {
                if (req.type == OrderType::Limit && priceStopPred(lvl->limitPrice)) {
                    break;
                }
                if (!checkStp) [[likely]] {
                    available += lvl->totalVolume;
                    if (available >= req.qty) {
                        return true;
                    }
                } else {
                    for (const Order* o = lvl->headOrder; o != nullptr; o = o->next) {
                        if (o->accountId == req.accountId) {
                            if (req.stp == StpMode::CancelAggressor || req.stp == StpMode::CancelBoth) {
                                return false;
                            }
                            continue; // CancelResting skips self-liquidity
                        }
                        available += o->qty;
                        if (available >= req.qty) {
                            return true;
                        }
                    }
                }
            }
            return false;
        };

        if (req.side == Side::Buy) {
            return scanLevels(asks_.best(), [&](Price p) noexcept { return p > req.price; });
        }
        return scanLevels(bids_.best(), [&](Price p) noexcept { return p < req.price; });
    }

    ObjectPool<Order> orderPool_;
    ObjectPool<Limit> limitPool_;

    // Tier 1: Zero-allocation Flat Tick Ladder + 3-level 64-bit Bitset + Intrusive Sorted Level List
    PriceSideLadder<true> bids_;
    PriceSideLadder<false> asks_;

    // Tier 3: Zero-allocation Open-Addressing Flat Hash Map (OrderId -> Order*)
    FlatHashMap<OrderId, Order*> orderMap_;

    Price tickSize_{1};
    Price lowerLimit_{0};
    Price upperLimit_{0};
    bool bandAnchored_{false};
    SequenceId sequence_{0};
};

} // namespace orderbook
