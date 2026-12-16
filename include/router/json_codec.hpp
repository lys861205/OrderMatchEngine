#pragma once

#include "common/types.hpp"

#include <charconv>
#include <cctype>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace orderbook::router {

struct ClientCommand {
    std::string op;       // "auth", "submit", "cancel", "modify", "ping"
    std::string symbol;   // e.g. "BTC-USDT"
    OrderId orderId{0};
    AccountId accountId{0};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    Price price{0};
    Quantity qty{0};
    TimeInForce tif{TimeInForce::GTC};
    StpMode stp{StpMode::None};
};

namespace detail {

inline void skipWs(std::string_view s, std::size_t& pos) noexcept {
    while (pos < s.size() && std::isspace(static_cast<unsigned char>(s[pos]))) {
        ++pos;
    }
}

inline std::optional<std::string_view> parseString(std::string_view s, std::size_t& pos) noexcept {
    skipWs(s, pos);
    if (pos >= s.size() || s[pos] != '"') return std::nullopt;
    ++pos;
    const std::size_t start = pos;
    while (pos < s.size() && s[pos] != '"') {
        if (s[pos] == '\\' && pos + 1 < s.size()) {
            pos += 2;
        } else {
            ++pos;
        }
    }
    if (pos >= s.size()) return std::nullopt;
    const std::string_view val = s.substr(start, pos - start);
    ++pos; // consume closing '"'
    return val;
}

inline std::optional<std::uint64_t> parseUint(std::string_view s, std::size_t& pos) noexcept {
    skipWs(s, pos);
    const std::size_t start = pos;
    while (pos < s.size() && std::isdigit(static_cast<unsigned char>(s[pos]))) {
        ++pos;
    }
    if (pos == start) return std::nullopt;
    std::uint64_t val = 0;
    auto [ptr, ec] = std::from_chars(s.data() + start, s.data() + pos, val);
    if (ec != std::errc{}) return std::nullopt;
    return val;
}

} // namespace detail

/**
 * @brief Lightweight zero-dependency JSON parser for flat command objects.
 */
[[nodiscard]] inline std::optional<ClientCommand> parseClientCommand(std::string_view json) {
    std::size_t pos = 0;
    detail::skipWs(json, pos);
    if (pos >= json.size() || json[pos] != '{') return std::nullopt;
    ++pos;

    ClientCommand cmd;
    bool first = true;
    while (pos < json.size()) {
        detail::skipWs(json, pos);
        if (pos < json.size() && json[pos] == '}') {
            ++pos;
            return cmd;
        }
        if (!first) {
            if (pos >= json.size() || json[pos] != ',') return std::nullopt;
            ++pos;
        }
        first = false;

        auto keyOpt = detail::parseString(json, pos);
        if (!keyOpt) return std::nullopt;
        const std::string_view key = *keyOpt;

        detail::skipWs(json, pos);
        if (pos >= json.size() || json[pos] != ':') return std::nullopt;
        ++pos;
        detail::skipWs(json, pos);
        if (pos >= json.size()) return std::nullopt;

        if (json[pos] == '"') {
            auto valOpt = detail::parseString(json, pos);
            if (!valOpt) return std::nullopt;
            const std::string_view val = *valOpt;
            if (key == "op") {
                cmd.op = std::string(val);
            } else if (key == "symbol") {
                cmd.symbol = std::string(val);
            } else if (key == "side") {
                if (val == "buy" || val == "BUY") cmd.side = Side::Buy;
                else if (val == "sell" || val == "SELL") cmd.side = Side::Sell;
                else return std::nullopt;
            } else if (key == "type") {
                if (val == "limit" || val == "LIMIT") cmd.type = OrderType::Limit;
                else if (val == "market" || val == "MARKET") cmd.type = OrderType::Market;
                else return std::nullopt;
            } else if (key == "tif") {
                if (val == "GTC" || val == "gtc") cmd.tif = TimeInForce::GTC;
                else if (val == "IOC" || val == "ioc") cmd.tif = TimeInForce::IOC;
                else if (val == "FOK" || val == "fok") cmd.tif = TimeInForce::FOK;
                else if (val == "PostOnly" || val == "POST_ONLY" || val == "post_only") {
                    cmd.tif = TimeInForce::PostOnly;
                } else {
                    return std::nullopt;
                }
            } else if (key == "stp") {
                if (val == "none" || val == "NONE") cmd.stp = StpMode::None;
                else if (val == "cancel_resting" || val == "CANCEL_RESTING") cmd.stp = StpMode::CancelResting;
                else if (val == "cancel_aggressor" || val == "CANCEL_AGGRESSOR") cmd.stp = StpMode::CancelAggressor;
                else if (val == "cancel_both" || val == "CANCEL_BOTH") cmd.stp = StpMode::CancelBoth;
                else return std::nullopt;
            }
        } else {
            auto numOpt = detail::parseUint(json, pos);
            if (!numOpt) return std::nullopt;
            const std::uint64_t num = *numOpt;
            if (key == "orderId") cmd.orderId = num;
            else if (key == "accountId") cmd.accountId = num;
            else if (key == "price" || key == "newPrice") cmd.price = num;
            else if (key == "qty" || key == "newQty") cmd.qty = num;
        }
    }
    return std::nullopt;
}

[[nodiscard]] inline std::string formatTradeJson(
    std::string_view symbol, const TradeEvent& t, std::string_view role) {
    std::string out;
    out.reserve(192);
    out += R"({"event":"trade","symbol":")";
    out += symbol;
    out += R"(","sequence":)";
    out += std::to_string(t.sequence);
    out += R"(,"makerOrderId":)";
    out += std::to_string(t.makerOrderId);
    out += R"(,"takerOrderId":)";
    out += std::to_string(t.takerOrderId);
    out += R"(,"price":)";
    out += std::to_string(t.price);
    out += R"(,"qty":)";
    out += std::to_string(t.qty);
    out += R"(,"role":")";
    out += role;
    out += R"("})";
    return out;
}

[[nodiscard]] inline std::string formatAcceptedJson(
    std::string_view symbol, const OrderAcceptedEvent& e) {
    std::string out;
    out.reserve(160);
    out += R"({"event":"accepted","symbol":")";
    out += symbol;
    out += R"(","sequence":)";
    out += std::to_string(e.sequence);
    out += R"(,"orderId":)";
    out += std::to_string(e.orderId);
    out += R"(,"price":)";
    out += std::to_string(e.price);
    out += R"(,"qty":)";
    out += std::to_string(e.qty);
    out += '}';
    return out;
}

[[nodiscard]] inline std::string formatCancelledJson(
    std::string_view symbol, const OrderCancelledEvent& e) {
    std::string out;
    out.reserve(160);
    out += R"({"event":"cancelled","symbol":")";
    out += symbol;
    out += R"(","sequence":)";
    out += std::to_string(e.sequence);
    out += R"(,"orderId":)";
    out += std::to_string(e.orderId);
    out += R"(,"remainingQty":)";
    out += std::to_string(e.remainingQty);
    out += R"(,"reason":)";
    out += std::to_string(static_cast<std::uint32_t>(e.reason));
    out += '}';
    return out;
}

[[nodiscard]] inline std::string formatModifiedJson(
    std::string_view symbol, const OrderModifiedEvent& e) {
    std::string out;
    out.reserve(192);
    out += R"({"event":"modified","symbol":")";
    out += symbol;
    out += R"(","sequence":)";
    out += std::to_string(e.sequence);
    out += R"(,"orderId":)";
    out += std::to_string(e.orderId);
    out += R"(,"oldPrice":)";
    out += std::to_string(e.oldPrice);
    out += R"(,"newPrice":)";
    out += std::to_string(e.newPrice);
    out += R"(,"oldQty":)";
    out += std::to_string(e.oldQty);
    out += R"(,"newQty":)";
    out += std::to_string(e.newQty);
    out += '}';
    return out;
}

[[nodiscard]] inline std::string formatRejectedJson(
    std::string_view symbol, const OrderRejectedEvent& e) {
    std::string out;
    out.reserve(160);
    out += R"({"event":"rejected","symbol":")";
    out += symbol;
    out += R"(","sequence":)";
    out += std::to_string(e.sequence);
    out += R"(,"orderId":)";
    out += std::to_string(e.orderId);
    out += R"(,"op":)";
    out += std::to_string(static_cast<std::uint32_t>(e.op));
    out += R"(,"reason":)";
    out += std::to_string(static_cast<std::uint32_t>(e.reason));
    out += '}';
    return out;
}

} // namespace orderbook::router
