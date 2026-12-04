#pragma once

#include <cstdint>
#include <vector>

namespace orderbook {

using Price = std::uint64_t;      // Fixed-point price in ticks (e.g., 10050 = 100.50)
using Quantity = std::uint64_t;   // Fixed-point quantity in lots
using OrderId = std::uint64_t;
using AccountId = std::uint64_t;
using SequenceId = std::uint64_t;
using SymbolId = std::uint32_t;

enum class Side : std::uint8_t {
    Buy = 0,
    Sell = 1
};

enum class OrderType : std::uint8_t {
    Limit = 0,
    Market = 1
};

enum class TimeInForce : std::uint8_t {
    GTC = 0,       // Good-Till-Cancel (rests on book if unfilled)
    IOC = 1,       // Immediate-Or-Cancel (fills immediately, cancels remainder)
    FOK = 2,       // Fill-Or-Kill (fills 100% immediately or cancels entire order)
    PostOnly = 3   // Maker-only (cancels if it would immediately cross the book)
};

enum class CancelReason : std::uint8_t {
    UserRequested = 0,
    MarketNoLiquidity = 1,
    SelfTradePrevention = 2,
    InvalidOrder = 3,
    ImmediateOrCancel = 4,
    FillOrKillNotFilled = 5,
    PostOnlyWouldCross = 6,
    OrderReplaced = 7
};

struct OrderRequest {
    OrderId orderId{0};
    AccountId accountId{0};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    Price price{0};      // Ignored for Market orders (or 0)
    Quantity qty{0};
    TimeInForce tif{TimeInForce::GTC};
};

struct ModifyOrderRequest {
    OrderId orderId{0};
    AccountId accountId{0};
    Price newPrice{0};
    Quantity newQty{0};
};

struct TradeEvent {
    SequenceId sequence{0};
    OrderId makerOrderId{0};
    OrderId takerOrderId{0};
    AccountId makerAccountId{0};
    AccountId takerAccountId{0};
    Side takerSide{Side::Buy};
    Price price{0};
    Quantity qty{0};
    Quantity makerRemainingQty{0};
    Quantity takerRemainingQty{0};
};

struct OrderAcceptedEvent {
    SequenceId sequence{0};
    OrderId orderId{0};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    Price price{0};
    Quantity qty{0};
};

struct OrderCancelledEvent {
    SequenceId sequence{0};
    OrderId orderId{0};
    Quantity remainingQty{0};
    CancelReason reason{CancelReason::UserRequested};
};

struct OrderModifiedEvent {
    SequenceId sequence{0};
    OrderId orderId{0};
    Price oldPrice{0};
    Price newPrice{0};
    Quantity oldQty{0};
    Quantity newQty{0};
};

struct PriceLevelSnapshot {
    Price price{0};
    Quantity totalVolume{0};
    std::uint32_t orderCount{0};
};

struct L2Snapshot {
    std::vector<PriceLevelSnapshot> bids;
    std::vector<PriceLevelSnapshot> asks;
};

} // namespace orderbook
