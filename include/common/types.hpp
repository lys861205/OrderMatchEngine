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

enum class StpMode : std::uint8_t {
    None = 0,            // Allow self-trade
    CancelResting = 1,   // Cancel resting Maker order; incoming Taker continues
    CancelAggressor = 2, // Cancel incoming Taker remainder; resting Maker stays
    CancelBoth = 3       // Cancel both resting Maker and incoming Taker remainder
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

enum class RejectOp : std::uint8_t {
    Submit = 0,
    Cancel = 1,
    Modify = 2
};

enum class RejectReason : std::uint8_t {
    InvalidOrder = 0,
    InvalidPrice = 1,
    InvalidTickSize = 2,
    PriceOutOfLimitBand = 3,
    DuplicateOrderId = 4,
    OrderNotFound = 5,
    UnauthorizedAccount = 6,
    PostOnlyWouldCross = 7
};

struct PriceLadderConfig {
    Price basePrice{0};   // 0 = auto-anchor around first valid limit price
    Price tickSize{1};    // Minimum price increment in ticks (>= 1)
    Price lowerLimit{0};  // Optional daily limit-down price (0 = disabled)
    Price upperLimit{0};  // Optional daily limit-up price (0 = disabled)
};

struct OrderRequest {
    OrderId orderId{0};
    AccountId accountId{0};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    Price price{0};      // Ignored for Market orders (or 0)
    Quantity qty{0};
    TimeInForce tif{TimeInForce::GTC};
    StpMode stp{StpMode::None};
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

struct OrderRejectedEvent {
    SequenceId sequence{0};
    OrderId orderId{0};
    AccountId accountId{0};
    RejectOp op{RejectOp::Submit};
    RejectReason reason{RejectReason::InvalidOrder};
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

struct OrderSnapshot {
    OrderId orderId{0};
    AccountId accountId{0};
    Side side{Side::Buy};
    Price price{0};
    Quantity qty{0};
    SequenceId sequence{0};
};

struct FullOrderBookSnapshot {
    std::vector<OrderSnapshot> bids; // Sorted high -> low
    std::vector<OrderSnapshot> asks; // Sorted low -> high
};

} // namespace orderbook
