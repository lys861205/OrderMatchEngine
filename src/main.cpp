#include "orderbook/order_book.hpp"

#include <iostream>

using namespace orderbook;

static void printSnapshot(const OrderBook& book) {
    const auto l2 = book.getL2Depth(5);
    std::cout << "--- L2 Order Book ---\n";
    std::cout << "ASKS:\n";
    for (auto it = l2.asks.rbegin(); it != l2.asks.rend(); ++it) {
        std::cout << "  Price=" << it->price << "  Vol=" << it->totalVolume
                  << "  Orders=" << it->orderCount << "\n";
    }
    std::cout << "BIDS:\n";
    for (const auto& b : l2.bids) {
        std::cout << "  Price=" << b.price << "  Vol=" << b.totalVolume
                  << "  Orders=" << b.orderCount << "\n";
    }
    std::cout << "---------------------\n";
}

int main() {
    OrderBook book;
    BufferedEventListener listener;

    // 1. Resting limit orders
    book.submitOrder({1, 100, Side::Sell, OrderType::Limit, 10200, 20}, listener);
    book.submitOrder({2, 101, Side::Sell, OrderType::Limit, 10100, 15}, listener);
    book.submitOrder({3, 102, Side::Sell, OrderType::Limit, 10100, 10}, listener);
    book.submitOrder({4, 103, Side::Buy, OrderType::Limit, 10000, 25}, listener);
    book.submitOrder({5, 104, Side::Buy, OrderType::Limit, 9900, 30}, listener);

    std::cout << "Initial book:\n";
    printSnapshot(book);

    // 2. Aggressive limit buy matching across price-time priority
    listener.clear();
    book.submitOrder({6, 105, Side::Buy, OrderType::Limit, 10150, 20}, listener);
    std::cout << "After Limit Buy 20 @ 10150:\n";
    for (const auto& t : listener.trades) {
        std::cout << "  TRADE: maker=" << t.makerOrderId
                  << " taker=" << t.takerOrderId
                  << " price=" << t.price
                  << " qty=" << t.qty << "\n";
    }
    printSnapshot(book);

    // 3. O(1) Cancel
    listener.clear();
    book.cancelOrder(4, listener);
    std::cout << "After Cancel Order #4:\n";
    printSnapshot(book);

    // 4. Market Sell sweeping remaining bids
    listener.clear();
    book.submitOrder({7, 106, Side::Sell, OrderType::Market, 0, 40}, listener);
    std::cout << "After Market Sell 40:\n";
    for (const auto& t : listener.trades) {
        std::cout << "  TRADE: maker=" << t.makerOrderId
                  << " taker=" << t.takerOrderId
                  << " price=" << t.price
                  << " qty=" << t.qty << "\n";
    }
    for (const auto& c : listener.cancelled) {
        std::cout << "  CANCELLED: orderId=" << c.orderId
                  << " remaining=" << c.remainingQty << "\n";
    }
    printSnapshot(book);

    return 0;
}
