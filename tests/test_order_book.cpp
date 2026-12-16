#ifdef NDEBUG
#undef NDEBUG
#endif

#include "common/memory_prefault.hpp"
#include "orderbook/flat_hash_map.hpp"
#include "orderbook/order_book.hpp"
#include "orderbook/price_ladder.hpp"
#include "orderbook/ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <iostream>
#include <memory>
#include <random>
#include <thread>
#include <unordered_map>

using namespace orderbook;

static void testLimitRestingAndL2Depth() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 10000, 50}, listener);
    book.submitOrder({2, 11, Side::Buy, OrderType::Limit, 10100, 30}, listener);
    book.submitOrder({3, 12, Side::Sell, OrderType::Limit, 10200, 40}, listener);
    book.submitOrder({4, 13, Side::Sell, OrderType::Limit, 10300, 60}, listener);

    assert(listener.trades.empty());
    assert(listener.accepted.size() == 4);
    assert(book.bestBid() == 10100);
    assert(book.bestBidVolume() == 30);
    assert(book.bestAsk() == 10200);
    assert(book.bestAskVolume() == 40);
    assert(book.activeOrderCount() == 4);

    auto l2 = book.getL2Depth(5);
    assert(l2.bids.size() == 2);
    assert(l2.bids[0].price == 10100 && l2.bids[0].totalVolume == 30);
    assert(l2.bids[1].price == 10000 && l2.bids[1].totalVolume == 50);
    assert(l2.asks.size() == 2);
    assert(l2.asks[0].price == 10200 && l2.asks[0].totalVolume == 40);
    assert(l2.asks[1].price == 10300 && l2.asks[1].totalVolume == 60);
}

static void testPriceTimePriority() {
    OrderBook book;
    BufferedEventListener listener;

    // Two asks at 10100 (FIFO: #1 then #2), one better ask at 10000 (#3)
    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10100, 10}, listener);
    book.submitOrder({2, 11, Side::Sell, OrderType::Limit, 10100, 15}, listener);
    book.submitOrder({3, 12, Side::Sell, OrderType::Limit, 10000, 20}, listener);

    // Aggressive buy at 10200 for qty 35:
    // Must match #3 (price 10000, qty 20) first -> Price Priority,
    // then #1 (price 10100, qty 10) -> Time Priority,
    // then #2 (price 10100, qty 5 partial)
    book.submitOrder({4, 13, Side::Buy, OrderType::Limit, 10200, 35}, listener);

    assert(listener.trades.size() == 3);
    assert(listener.trades[0].makerOrderId == 3 && listener.trades[0].price == 10000 && listener.trades[0].qty == 20);
    assert(listener.trades[1].makerOrderId == 1 && listener.trades[1].price == 10100 && listener.trades[1].qty == 10);
    assert(listener.trades[2].makerOrderId == 2 && listener.trades[2].price == 10100 && listener.trades[2].qty == 5);

    assert(book.bestAsk() == 10100);
    assert(book.bestAskVolume() == 10);
    assert(!book.bestBid().has_value());
    assert(book.activeOrderCount() == 1);
}

static void testPartialFillAndRestOnBook() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 25}, listener);
    // Limit buy for 40 @ 10050 -> fills 25 @ 10000, rests 15 @ 10050
    book.submitOrder({2, 11, Side::Buy, OrderType::Limit, 10050, 40}, listener);

    assert(listener.trades.size() == 1);
    assert(listener.trades[0].qty == 25);
    assert(listener.trades[0].price == 10000);
    assert(!book.bestAsk().has_value());
    assert(book.bestBid() == 10050);
    assert(book.bestBidVolume() == 15);
    assert(book.activeOrderCount() == 1);
}

static void testMarketOrderNeverRests() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 11, Side::Sell, OrderType::Limit, 10200, 15}, listener);

    // Market buy for 50 -> sweeps 10 + 15 = 25, remaining 25 cancelled (MarketNoLiquidity)
    book.submitOrder({3, 12, Side::Buy, OrderType::Market, 0, 50}, listener);

    assert(listener.trades.size() == 2);
    assert(listener.trades[0].qty == 10 && listener.trades[0].price == 10000);
    assert(listener.trades[1].qty == 15 && listener.trades[1].price == 10200);
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].orderId == 3);
    assert(listener.cancelled[0].remainingQty == 25);
    assert(listener.cancelled[0].reason == CancelReason::MarketNoLiquidity);
    assert(book.activeOrderCount() == 0);
    assert(!book.bestAsk().has_value());
    assert(!book.bestBid().has_value());
}

static void testMarketSellOrder() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 10500, 10}, listener);
    book.submitOrder({2, 11, Side::Buy, OrderType::Limit, 10400, 20}, listener);

    book.submitOrder({3, 12, Side::Sell, OrderType::Market, 0, 18}, listener);

    assert(listener.trades.size() == 2);
    assert(listener.trades[0].makerOrderId == 1 && listener.trades[0].price == 10500 && listener.trades[0].qty == 10);
    assert(listener.trades[1].makerOrderId == 2 && listener.trades[1].price == 10400 && listener.trades[1].qty == 8);
    assert(listener.cancelled.empty());
    assert(book.bestBid() == 10400);
    assert(book.bestBidVolume() == 12);
}

static void testCancelO1HeadMiddleTailAndEmptyLevel() {
    OrderBook book;
    BufferedEventListener listener;

    // 3 orders at 10000: head(#1), middle(#2), tail(#3), plus #4 at 9900
    book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 10, Side::Buy, OrderType::Limit, 10000, 20}, listener);
    book.submitOrder({3, 10, Side::Buy, OrderType::Limit, 10000, 30}, listener);
    book.submitOrder({4, 10, Side::Buy, OrderType::Limit, 9900, 40}, listener);

    assert(book.bestBidVolume() == 60);

    // Cancel middle (#2)
    assert(book.cancelOrder(2, listener));
    assert(book.bestBidVolume() == 40);
    // Cancel head (#1)
    assert(book.cancelOrder(1, listener));
    assert(book.bestBidVolume() == 30);
    // Cancel tail (#3) -> level 10000 empties, bestBid drops to 9900
    assert(book.cancelOrder(3, listener));
    assert(book.bestBid() == 9900);
    assert(book.bestBidVolume() == 40);
    assert(book.bidLevelCount() == 1);

    // Double cancel returns false
    assert(!book.cancelOrder(3, listener));

    // Cancel #4 -> book empty
    assert(book.cancelOrder(4, listener));
    assert(!book.bestBid().has_value());
    assert(book.activeOrderCount() == 0);
}

static void testInvalidOrders() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({0, 1, Side::Buy, OrderType::Limit, 100, 10}, listener);   // invalid id=0
    book.submitOrder({1, 1, Side::Buy, OrderType::Limit, 100, 0}, listener);    // invalid qty=0
    book.submitOrder({2, 1, Side::Buy, OrderType::Limit, 0, 10}, listener);     // invalid limit price=0
    assert(listener.cancelled.size() == 3);
    assert(book.activeOrderCount() == 0);

    // Duplicate orderId
    book.submitOrder({10, 1, Side::Buy, OrderType::Limit, 100, 10}, listener);
    book.submitOrder({10, 1, Side::Buy, OrderType::Limit, 100, 10}, listener);
    assert(listener.cancelled.size() == 4);
    assert(book.activeOrderCount() == 1);
}

static void testRandomizedStressInvariants() {
    OrderBook book(131072, 8192);
    NoOpListener listener;

    std::mt19937_64 rng(42);
    std::uniform_int_distribution<int> opDist(0, 99);
    std::uniform_int_distribution<Price> priceDist(9500, 10500);
    std::uniform_int_distribution<Quantity> qtyDist(1, 100);

    OrderId nextId = 1;
    std::vector<OrderId> liveIds;
    liveIds.reserve(50000);

    for (int i = 0; i < 100000; ++i) {
        int op = opDist(rng);
        if (op < 55) {
            // Limit order
            Side side = (op % 2 == 0) ? Side::Buy : Side::Sell;
            OrderId id = nextId++;
            book.submitOrder({id, 1, side, OrderType::Limit, priceDist(rng), qtyDist(rng)}, listener);
            liveIds.push_back(id);
        } else if (op < 65) {
            // Market order
            Side side = (op % 2 == 0) ? Side::Buy : Side::Sell;
            book.submitOrder({nextId++, 1, side, OrderType::Market, 0, qtyDist(rng)}, listener);
        } else if (!liveIds.empty()) {
            // Cancel random historical order
            std::uniform_int_distribution<std::size_t> idxDist(0, liveIds.size() - 1);
            std::size_t idx = idxDist(rng);
            book.cancelOrder(liveIds[idx], listener);
            liveIds[idx] = liveIds.back();
            liveIds.pop_back();
        }

        // Invariant: book must never be crossed (bestBid < bestAsk)
        if (book.bestBid().has_value() && book.bestAsk().has_value()) {
            assert(*book.bestBid() < *book.bestAsk());
        }
    }
}

static void testIOC() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 11, Side::Sell, OrderType::Limit, 10100, 20}, listener);

    // Limit IOC Buy 25 @ 10050 -> fills 10 @ 10000, cancels remaining 15 (does not rest!)
    book.submitOrder({3, 12, Side::Buy, OrderType::Limit, 10050, 25, TimeInForce::IOC}, listener);

    assert(listener.trades.size() == 1);
    assert(listener.trades[0].makerOrderId == 1 && listener.trades[0].qty == 10);
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].orderId == 3);
    assert(listener.cancelled[0].remainingQty == 15);
    assert(listener.cancelled[0].reason == CancelReason::ImmediateOrCancel);
    assert(!book.bestBid().has_value());
    assert(book.bestAsk() == 10100);
    assert(book.activeOrderCount() == 1);
}

static void testFOK() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 11, Side::Sell, OrderType::Limit, 10100, 15}, listener);

    // 1) FOK Buy 30 @ 10100 -> only 25 available -> entire order killed, 0 trades, book untouched
    book.submitOrder({3, 12, Side::Buy, OrderType::Limit, 10100, 30, TimeInForce::FOK}, listener);
    assert(listener.trades.empty());
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].orderId == 3);
    assert(listener.cancelled[0].remainingQty == 30);
    assert(listener.cancelled[0].reason == CancelReason::FillOrKillNotFilled);
    assert(book.activeOrderCount() == 2);

    // 2) FOK Buy 25 @ 10100 -> exactly 25 available -> fills 100%
    listener.clear();
    book.submitOrder({4, 12, Side::Buy, OrderType::Limit, 10100, 25, TimeInForce::FOK}, listener);
    assert(listener.trades.size() == 2);
    assert(listener.cancelled.empty());
    assert(book.activeOrderCount() == 0);
}

static void testPostOnly() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 11, Side::Buy, OrderType::Limit, 9900, 10}, listener);

    // 1) PostOnly Buy @ 10000 -> would cross Ask 10000 -> rejected, 0 trades
    book.submitOrder({3, 12, Side::Buy, OrderType::Limit, 10000, 5, TimeInForce::PostOnly}, listener);
    assert(listener.trades.empty());
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].orderId == 3);
    assert(listener.cancelled[0].reason == CancelReason::PostOnlyWouldCross);
    assert(book.activeOrderCount() == 2);

    // 2) PostOnly Sell @ 9900 -> would cross Bid 9900 -> rejected
    listener.clear();
    book.submitOrder({4, 13, Side::Sell, OrderType::Limit, 9900, 5, TimeInForce::PostOnly}, listener);
    assert(listener.trades.empty());
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].reason == CancelReason::PostOnlyWouldCross);

    // 3) PostOnly Buy @ 9950 -> does not cross -> rests on book as new bestBid
    listener.clear();
    book.submitOrder({5, 12, Side::Buy, OrderType::Limit, 9950, 15, TimeInForce::PostOnly}, listener);
    assert(listener.trades.empty());
    assert(listener.cancelled.empty());
    assert(book.bestBid() == 9950);
    assert(book.bestBidVolume() == 15);
    assert(book.activeOrderCount() == 3);

    // 4) Market + PostOnly -> invalid
    listener.clear();
    book.submitOrder({6, 12, Side::Buy, OrderType::Market, 0, 10, TimeInForce::PostOnly}, listener);
    assert(listener.cancelled.size() == 1);
    assert(listener.cancelled[0].reason == CancelReason::InvalidOrder);
}

static void testSpscRingBufferAndListener() {
    static_assert(OrderBookListener<RingBufferListener<1024>>);

    // 1. Basic wrap-around & full/empty checks
    SpscRingBuffer<int, 4> smallRing; // usable capacity = 3
    (void)smallRing;
    assert(smallRing.empty());
    assert(smallRing.tryPush(10));
    assert(smallRing.tryPush(20));
    assert(smallRing.tryPush(30));
    assert(!smallRing.tryPush(40)); // full

    int v = 0;
    (void)v;
    assert(smallRing.tryPop(v) && v == 10);
    assert(smallRing.tryPop(v) && v == 20);
    assert(smallRing.tryPush(40)); // wrap around
    assert(smallRing.tryPop(v) && v == 30);
    assert(smallRing.tryPop(v) && v == 40);
    assert(smallRing.empty());

    // 2. Multi-threaded Producer (OrderBook) -> Consumer (Async Drainer)
    auto ring = std::make_unique<SpscRingBuffer<OrderBookEvent, 65536>>();
    RingBufferListener<65536> listener(*ring);
    std::atomic<bool> producerDone{false};

    std::size_t consumedAccepted = 0;
    std::size_t consumedTrades = 0;
    std::size_t consumedCancelled = 0;
    SequenceId lastSeq = 0;

    std::thread consumer([&]() {
        auto handleEvent = [&](const OrderBookEvent& ev) {
            SequenceId seq = 0;
            switch (ev.type) {
                case EventType::OrderAccepted:
                    ++consumedAccepted;
                    seq = ev.accepted.sequence;
                    break;
                case EventType::Trade:
                    ++consumedTrades;
                    seq = ev.trade.sequence;
                    break;
                case EventType::OrderCancelled:
                    ++consumedCancelled;
                    seq = ev.cancelled.sequence;
                    break;
                case EventType::OrderModified:
                    seq = ev.modified.sequence;
                    break;
                case EventType::OrderRejected:
                    seq = ev.rejected.sequence;
                    break;
            }
            assert(seq >= lastSeq);
            lastSeq = seq;
        };

        while (!producerDone.load(std::memory_order_acquire) || !ring->empty()) {
            if (ring->popBatch(256, handleEvent) == 0) {
                std::this_thread::yield();
            }
        }
    });

    constexpr std::size_t kPairs = 25000; // 25k resting sells + 25k matching buys = 50k orders
    OrderBook book(65536, 4096);
    OrderId id = 1;
    for (std::size_t i = 0; i < kPairs; ++i) {
        book.submitOrder({id++, 1, Side::Sell, OrderType::Limit, 10000, 10}, listener);
        book.submitOrder({id++, 2, Side::Buy, OrderType::Limit, 10000, 10}, listener);
    }
    producerDone.store(true, std::memory_order_release);
    consumer.join();

    assert(consumedAccepted == kPairs * 2);
    assert(consumedTrades == kPairs);
    assert(consumedCancelled == 0);
    assert(book.activeOrderCount() == 0);
}

static void testModifyOrder() {
    OrderBook book;
    BufferedEventListener listener;

    // 1. Branch A: Same price, qty decreased -> preserves queue position!
    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 11, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    assert(book.modifyOrder({1, 10, 10000, 5}, listener));
    assert(listener.modified.size() == 1);
    assert(listener.modified[0].oldQty == 10 && listener.modified[0].newQty == 5);
    assert(book.bestAskVolume() == 15);

    // Match 8 -> #1 (head) must fill 5 first, then #2 fills 3
    listener.clear();
    book.submitOrder({3, 12, Side::Buy, OrderType::Limit, 10000, 8}, listener);
    assert(listener.trades.size() == 2);
    assert(listener.trades[0].makerOrderId == 1 && listener.trades[0].qty == 5);
    assert(listener.trades[1].makerOrderId == 2 && listener.trades[1].qty == 3);
    assert(book.bestAskVolume() == 7);

    // 2. Branch B: Same price, qty increased -> moves to tail (loses queue position!)
    // #2 currently has 7 left at 10000; add #4 (10) behind #2, then increase #2 to 15 -> #4 becomes head!
    listener.clear();
    book.submitOrder({4, 13, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    assert(book.modifyOrder({2, 11, 10000, 15}, listener));
    assert(listener.modified.size() == 1);
    assert(listener.modified[0].oldQty == 7 && listener.modified[0].newQty == 15);
    assert(book.bestAskVolume() == 25);

    // Match 12 -> #4 must fill 10 first, then #2 fills 2
    listener.clear();
    book.submitOrder({5, 14, Side::Buy, OrderType::Limit, 10000, 12}, listener);
    assert(listener.trades.size() == 2);
    assert(listener.trades[0].makerOrderId == 4 && listener.trades[0].qty == 10);
    assert(listener.trades[1].makerOrderId == 2 && listener.trades[1].qty == 2);
    assert(book.bestAskVolume() == 13);

    // 3. Branch C: Price changed (no cross) -> old level cleaned, moved to new price
    listener.clear();
    assert(book.modifyOrder({2, 11, 10100, 13}, listener));
    assert(book.bestAsk() == 10100);
    assert(book.bestAskVolume() == 13);
    assert(book.askLevelCount() == 1);

    // 4. Branch C: Price changed (crosses opposite side) -> immediate match
    listener.clear();
    book.submitOrder({6, 15, Side::Buy, OrderType::Limit, 9900, 10}, listener);
    // Modify buy #6 price from 9900 -> 10100 for qty 15 -> fills all 13 of ask #2, rests 2 @ 10100
    assert(book.modifyOrder({6, 15, 10100, 15}, listener));
    assert(listener.trades.size() == 1);
    assert(listener.trades[0].makerOrderId == 2 && listener.trades[0].qty == 13);
    assert(!book.bestAsk().has_value());
    assert(book.bestBid() == 10100);
    assert(book.bestBidVolume() == 2);

    // 5. Edge cases: wrong accountId, invalid price=0, nonexistent order, newQty=0 cancels
    assert(!book.modifyOrder({6, 999, 10100, 5}, listener)); // wrong account
    assert(!book.modifyOrder({6, 15, 0, 5}, listener));     // price 0
    assert(!book.modifyOrder({999, 15, 10100, 5}, listener)); // not found
    assert(book.modifyOrder({6, 15, 10100, 0}, listener));  // qty=0 -> cancel
    assert(!book.bestBid().has_value());
    assert(book.activeOrderCount() == 0);
}

static void testGetAllOrdersSorting() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 9900, 10}, listener);
    book.submitOrder({2, 11, Side::Buy, OrderType::Limit, 10100, 20}, listener);
    book.submitOrder({3, 12, Side::Buy, OrderType::Limit, 10000, 30}, listener);
    book.submitOrder({4, 13, Side::Buy, OrderType::Limit, 10100, 25}, listener);

    book.submitOrder({5, 14, Side::Sell, OrderType::Limit, 10500, 50}, listener);
    book.submitOrder({6, 15, Side::Sell, OrderType::Limit, 10200, 15}, listener);
    book.submitOrder({7, 16, Side::Sell, OrderType::Limit, 10300, 40}, listener);
    book.submitOrder({8, 17, Side::Sell, OrderType::Limit, 10200, 35}, listener);

    const auto snap = book.getAllOrders();
    assert(snap.bids.size() == 4);
    assert(snap.bids[0].orderId == 2 && snap.bids[0].price == 10100);
    assert(snap.bids[1].orderId == 4 && snap.bids[1].price == 10100);
    assert(snap.bids[2].orderId == 3 && snap.bids[2].price == 10000);
    assert(snap.bids[3].orderId == 1 && snap.bids[3].price == 9900);

    assert(snap.asks.size() == 4);
    assert(snap.asks[0].orderId == 6 && snap.asks[0].price == 10200);
    assert(snap.asks[1].orderId == 8 && snap.asks[1].price == 10200);
    assert(snap.asks[2].orderId == 7 && snap.asks[2].price == 10300);
    assert(snap.asks[3].orderId == 5 && snap.asks[3].price == 10500);
}

static void testCacheLineSizesAndFlatHashMap() {
    static_assert(sizeof(Order) == 64);
    static_assert(sizeof(Limit) == 64);

    FlatHashMap<OrderId, std::uint64_t> fmap(64);
    std::unordered_map<OrderId, std::uint64_t> ref;

    // Key 0 (EmptyKey) must never match or insert
    assert(!fmap.contains(0));
    assert(!fmap.emplace(0, 123));
    assert(!fmap.erase(0));

    std::mt19937_64 rng(2026);
    std::uniform_int_distribution<OrderId> keyDist(1, 4000);

    for (int i = 0; i < 60000; ++i) {
        const OrderId k = keyDist(rng);
        if ((i % 3) != 0) {
            const std::uint64_t v = k * 7 + static_cast<std::uint64_t>(i);
            const bool r1 = fmap.emplace(k, v);
            const bool r2 = ref.emplace(k, v).second;
            assert(r1 == r2);
        } else {
            const bool r1 = fmap.erase(k);
            const bool r2 = (ref.erase(k) > 0);
            assert(r1 == r2);
        }
    }

    assert(fmap.size() == ref.size());
    for (const auto& [k, v] : ref) {
        assert(fmap.contains(k));
        assert(fmap.findVal(k) == v);
    }
}

static void testPriceSideLadderBitsetBoundariesAndOutliers() {
    // Anchor band explicitly at [10000, 10000 + 65536) with tickSize = 1
    OrderBook book(4096, 1024, PriceLadderConfig{.basePrice = 10000, .tickSize = 1});
    BufferedEventListener listener;

    // Cross L2 word boundaries (63/64), L1 word boundaries (4095/4096), band edges (0, 65535),
    // PLUS low outliers (< 10000) and high outlier (>= 75536)
    const Price askPrices[] = {
        80000,          // high outlier (>= 75536)
        10000 + 65535,  // max in-band tick
        10000 + 4096,   // L1 word 1 start
        10000 + 4095,   // L1 word 0 end
        10000 + 64,     // L2 word 1 start
        10000 + 63,     // L2 word 0 end
        10000 + 0,      // min in-band tick
        5000,           // low outlier (< 10000)
        9000            // second low outlier (< 10000)
    };

    const std::size_t insertOrder[] = {4, 0, 7, 2, 5, 1, 8, 3, 6};
    OrderId nextId = 1;
    for (std::size_t idx : insertOrder) {
        book.submitOrder({nextId++, 10, Side::Sell, OrderType::Limit, askPrices[idx], 10}, listener);
    }

    const auto snap = book.getAllOrders();
    assert(snap.asks.size() == 9);
    for (std::size_t i = 1; i < snap.asks.size(); ++i) {
        assert(snap.asks[i - 1].price < snap.asks[i].price);
    }
    assert(snap.asks.front().price == 5000);
    assert(snap.asks.back().price == 80000);

    for (OrderId id = 1; id < nextId; ++id) {
        assert(book.cancelOrder(id, 10, listener));
    }
    assert(book.activeOrderCount() == 0);
    assert(book.askLevelCount() == 0);
    assert(!book.bestAsk().has_value());
}

static void testAccountAuthLimitBandAndRejectEvents() {
    // Futures/A-share style daily limit board: [9000, 11000], tickSize = 5
    OrderBook book(1024, 256, PriceLadderConfig{
        .basePrice = 9000,
        .tickSize = 5,
        .lowerLimit = 9000,
        .upperLimit = 11000
    });
    BufferedEventListener listener;

    // Invalid tick alignment (10003 % 5 != 0) and out-of-band limit-up/down prices
    book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 10003, 10}, listener);
    book.submitOrder({2, 10, Side::Buy, OrderType::Limit, 8995, 10}, listener);
    book.submitOrder({3, 10, Side::Sell, OrderType::Limit, 11005, 10}, listener);
    assert(listener.cancelled.size() == 3);
    assert(book.activeOrderCount() == 0);

    // Valid order on tick boundary
    listener.clear();
    book.submitOrder({10, 100, Side::Buy, OrderType::Limit, 10005, 20}, listener);
    assert(book.activeOrderCount() == 1);

    // Unauthorized cancel from wrong account (account 999 != 100) -> rejected, order untouched!
    assert(!book.cancelOrder(10, 999, listener));
    assert(book.activeOrderCount() == 1);
    assert(listener.rejected.size() == 1);
    assert(listener.rejected[0].op == RejectOp::Cancel);
    assert(listener.rejected[0].reason == RejectReason::UnauthorizedAccount);

    // Cancel non-existent order -> rejected with OrderNotFound
    assert(!book.cancelOrder(9999, 100, listener));
    assert(listener.rejected.size() == 2);
    assert(listener.rejected[1].reason == RejectReason::OrderNotFound);

    // Modify to unaligned tick -> rejected with InvalidTickSize, resting order untouched
    assert(!book.modifyOrder({10, 100, 10002, 20}, listener));
    assert(listener.rejected.size() == 3);
    assert(listener.rejected[2].op == RejectOp::Modify);
    assert(listener.rejected[2].reason == RejectReason::InvalidTickSize);
    assert(book.bestBid() == 10005);

    // Authorized cancel succeeds
    assert(book.cancelOrder(10, 100, listener));
    assert(book.activeOrderCount() == 0);
}

static void testPostOnlyModifyPreservesRestingOrderOnCross() {
    OrderBook book;
    BufferedEventListener listener;

    book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
    book.submitOrder({2, 20, Side::Buy, OrderType::Limit, 9900, 15, TimeInForce::PostOnly}, listener);
    listener.clear();

    // Attempt to amend PostOnly bid #2 from 9900 -> 10000 (crosses ask @ 10000):
    // Must atomically reject and preserve resting PostOnly order #2 at 9900!
    assert(!book.modifyOrder({2, 20, 10000, 15}, listener));
    assert(listener.cancelled.empty());
    assert(listener.trades.empty());
    assert(listener.rejected.size() == 1);
    assert(listener.rejected[0].op == RejectOp::Modify);
    assert(listener.rejected[0].reason == RejectReason::PostOnlyWouldCross);
    assert(book.bestBid() == 9900);
    assert(book.bestBidVolume() == 15);
    assert(book.activeOrderCount() == 2);
}

static void testSelfTradePreventionModesAndFok() {
    // 1. CancelResting: self-maker cancelled, taker continues matching counterparty & rests remainder
    {
        OrderBook book;
        BufferedEventListener listener;
        book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener); // same acct 10
        book.submitOrder({2, 20, Side::Sell, OrderType::Limit, 10000, 8}, listener);  // counterparty 20
        listener.clear();

        book.submitOrder({3, 10, Side::Buy, OrderType::Limit, 10000, 12,
                          TimeInForce::GTC, StpMode::CancelResting}, listener);
        assert(listener.cancelled.size() == 1);
        assert(listener.cancelled[0].orderId == 1);
        assert(listener.cancelled[0].reason == CancelReason::SelfTradePrevention);
        assert(listener.trades.size() == 1);
        assert(listener.trades[0].makerOrderId == 2 && listener.trades[0].qty == 8);
        assert(book.bestBid() == 10000 && book.bestBidVolume() == 4);
        assert(!book.bestAsk().has_value());
    }

    // 2. CancelAggressor: resting maker untouched, incoming taker cancelled
    {
        OrderBook book;
        BufferedEventListener listener;
        book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
        listener.clear();

        book.submitOrder({2, 10, Side::Buy, OrderType::Limit, 10000, 15,
                          TimeInForce::GTC, StpMode::CancelAggressor}, listener);
        assert(listener.trades.empty());
        assert(listener.cancelled.size() == 1);
        assert(listener.cancelled[0].orderId == 2);
        assert(listener.cancelled[0].remainingQty == 15);
        assert(listener.cancelled[0].reason == CancelReason::SelfTradePrevention);
        assert(book.bestAsk() == 10000 && book.bestAskVolume() == 10);
        assert(!book.bestBid().has_value());
    }

    // 3. CancelBoth: both resting maker and incoming taker cancelled
    {
        OrderBook book;
        BufferedEventListener listener;
        book.submitOrder({1, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener);
        listener.clear();

        book.submitOrder({2, 10, Side::Buy, OrderType::Limit, 10000, 15,
                          TimeInForce::GTC, StpMode::CancelBoth}, listener);
        assert(listener.trades.empty());
        assert(listener.cancelled.size() == 2);
        assert(listener.cancelled[0].orderId == 1 &&
               listener.cancelled[0].reason == CancelReason::SelfTradePrevention);
        assert(listener.cancelled[1].orderId == 2 &&
               listener.cancelled[1].reason == CancelReason::SelfTradePrevention);
        assert(book.activeOrderCount() == 0);
    }

    // 4. FOK + STP: self-liquidity cannot count toward FOK full-fill requirement
    {
        OrderBook book;
        BufferedEventListener listener;
        book.submitOrder({1, 20, Side::Sell, OrderType::Limit, 10000, 10}, listener); // counterparty
        book.submitOrder({2, 10, Side::Sell, OrderType::Limit, 10000, 10}, listener); // self
        listener.clear();

        book.submitOrder({3, 10, Side::Buy, OrderType::Limit, 10000, 15,
                          TimeInForce::FOK, StpMode::CancelResting}, listener);
        assert(listener.trades.empty());
        assert(listener.cancelled.size() == 1);
        assert(listener.cancelled[0].orderId == 3);
        assert(listener.cancelled[0].reason == CancelReason::FillOrKillNotFilled);
        assert(book.activeOrderCount() == 2);
        assert(book.bestAskVolume() == 20);
    }
}

static void testMemoryPrefaultHugePageAndMlock() {
    (void)lockProcessMemory();

    // 1. Small buffer (< 64 KB) -> aligned heap backing, zeroed & pre-faulted
    {
        PrefaultedBuffer<Order> smallBuf(16);
        assert(smallBuf.size() == 16);
        assert(smallBuf.data() != nullptr);
        assert((reinterpret_cast<std::uintptr_t>(smallBuf.data()) % 64U) == 0);
        assert(smallBuf.backingMode() == BackingMode::AlignedHeap);
        for (std::size_t i = 0; i < smallBuf.size(); ++i) {
            assert(smallBuf[i].orderId == 0 && smallBuf[i].qty == 0);
            smallBuf[i].orderId = i + 1;
        }
        smallBuf.warmTlb();
    }

    // 2. Large buffer (>= 2 MB: 65536 * 64B = 4 MB) -> mmap / HugePage backing + move semantics
    {
        PrefaultedBuffer<Order> largeBuf(65536);
        assert(largeBuf.size() == 65536);
        assert(largeBuf.mappedBytes() >= 65536 * sizeof(Order));
        assert((reinterpret_cast<std::uintptr_t>(largeBuf.data()) % 64U) == 0);
#if defined(__linux__) || defined(__APPLE__)
        assert(largeBuf.backingMode() == BackingMode::MmapNormalOrThp ||
               largeBuf.backingMode() == BackingMode::MmapExplicitHugePage);
#endif
        largeBuf[0].orderId = 1001;
        largeBuf[65535].orderId = 9999;

        PrefaultedBuffer<Order> movedBuf(std::move(largeBuf));
        assert(largeBuf.data() == nullptr && largeBuf.empty());
        assert(movedBuf.size() == 65536);
        assert(movedBuf[0].orderId == 1001 && movedBuf[65535].orderId == 9999);
        movedBuf.warmTlb();
    }

    // 3. OrderBook full warmMemory() smoke test
    {
        OrderBook book(65536, 4096);
        book.warmMemory();
        BufferedEventListener listener;
        book.submitOrder({1, 10, Side::Buy, OrderType::Limit, 10000, 25}, listener);
        assert(book.bestBid() == 10000);
    }
}

int main() {
    testMemoryPrefaultHugePageAndMlock();
    testLimitRestingAndL2Depth();
    testPriceTimePriority();
    testPartialFillAndRestOnBook();
    testMarketOrderNeverRests();
    testMarketSellOrder();
    testCancelO1HeadMiddleTailAndEmptyLevel();
    testInvalidOrders();
    testRandomizedStressInvariants();
    testIOC();
    testFOK();
    testPostOnly();
    testSpscRingBufferAndListener();
    testModifyOrder();
    testGetAllOrdersSorting();
    testCacheLineSizesAndFlatHashMap();
    testPriceSideLadderBitsetBoundariesAndOutliers();
    testAccountAuthLimitBandAndRejectEvents();
    testPostOnlyModifyPreservesRestingOrderOnCross();
    testSelfTradePreventionModesAndFok();

    std::cout << "All OrderBook unit tests passed!\n";
    return 0;
}
