#pragma once

#include "common/types.hpp"

#include <nlohmann/json.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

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

[[nodiscard]] inline std::optional<std::uint64_t> extractUint64(const nlohmann::json& val) noexcept {
    if (val.is_number_unsigned()) {
        return val.get<std::uint64_t>();
    }
    if (val.is_number_integer()) {
        const auto signedVal = val.get<std::int64_t>();
        if (signedVal >= 0) {
            return static_cast<std::uint64_t>(signedVal);
        }
    }
    return std::nullopt;
}

} // namespace detail

/**
 * @brief Parses a JSON client command object using nlohmann/json.
 */
[[nodiscard]] inline std::optional<ClientCommand> parseClientCommand(std::string_view rawJson) {
    const nlohmann::json doc = nlohmann::json::parse(rawJson, nullptr, /*allow_exceptions=*/false);
    if (doc.is_discarded() || !doc.is_object()) {
        return std::nullopt;
    }

    ClientCommand cmd;
    for (const auto& [key, item] : doc.items()) {
        if (key == "op") {
            if (!item.is_string()) return std::nullopt;
            cmd.op = item.get<std::string>();
        } else if (key == "symbol") {
            if (!item.is_string()) return std::nullopt;
            cmd.symbol = item.get<std::string>();
        } else if (key == "side") {
            if (!item.is_string()) return std::nullopt;
            const auto val = item.get_ref<const std::string&>();
            if (val == "buy" || val == "BUY") cmd.side = Side::Buy;
            else if (val == "sell" || val == "SELL") cmd.side = Side::Sell;
            else return std::nullopt;
        } else if (key == "type") {
            if (!item.is_string()) return std::nullopt;
            const auto val = item.get_ref<const std::string&>();
            if (val == "limit" || val == "LIMIT") cmd.type = OrderType::Limit;
            else if (val == "market" || val == "MARKET") cmd.type = OrderType::Market;
            else return std::nullopt;
        } else if (key == "tif") {
            if (!item.is_string()) return std::nullopt;
            const auto val = item.get_ref<const std::string&>();
            if (val == "GTC" || val == "gtc") cmd.tif = TimeInForce::GTC;
            else if (val == "IOC" || val == "ioc") cmd.tif = TimeInForce::IOC;
            else if (val == "FOK" || val == "fok") cmd.tif = TimeInForce::FOK;
            else if (val == "PostOnly" || val == "POST_ONLY" || val == "post_only") {
                cmd.tif = TimeInForce::PostOnly;
            } else {
                return std::nullopt;
            }
        } else if (key == "stp") {
            if (!item.is_string()) return std::nullopt;
            const auto val = item.get_ref<const std::string&>();
            if (val == "none" || val == "NONE") cmd.stp = StpMode::None;
            else if (val == "cancel_resting" || val == "CANCEL_RESTING") cmd.stp = StpMode::CancelResting;
            else if (val == "cancel_aggressor" || val == "CANCEL_AGGRESSOR") cmd.stp = StpMode::CancelAggressor;
            else if (val == "cancel_both" || val == "CANCEL_BOTH") cmd.stp = StpMode::CancelBoth;
            else return std::nullopt;
        } else if (key == "orderId") {
            const auto numOpt = detail::extractUint64(item);
            if (!numOpt) return std::nullopt;
            cmd.orderId = *numOpt;
        } else if (key == "accountId") {
            const auto numOpt = detail::extractUint64(item);
            if (!numOpt) return std::nullopt;
            cmd.accountId = *numOpt;
        } else if (key == "price" || key == "newPrice") {
            const auto numOpt = detail::extractUint64(item);
            if (!numOpt) return std::nullopt;
            cmd.price = *numOpt;
        } else if (key == "qty" || key == "newQty") {
            const auto numOpt = detail::extractUint64(item);
            if (!numOpt) return std::nullopt;
            cmd.qty = *numOpt;
        }
    }
    return cmd;
}

[[nodiscard]] inline std::string formatTradeJson(
    std::string_view symbol, const TradeEvent& t, std::string_view role) {
    nlohmann::ordered_json j = {
        {"event", "trade"},
        {"symbol", symbol},
        {"sequence", t.sequence},
        {"makerOrderId", t.makerOrderId},
        {"takerOrderId", t.takerOrderId},
        {"price", t.price},
        {"qty", t.qty},
        {"role", role}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatAcceptedJson(
    std::string_view symbol, const OrderAcceptedEvent& e) {
    nlohmann::ordered_json j = {
        {"event", "accepted"},
        {"symbol", symbol},
        {"sequence", e.sequence},
        {"orderId", e.orderId},
        {"price", e.price},
        {"qty", e.qty}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatCancelledJson(
    std::string_view symbol, const OrderCancelledEvent& e) {
    nlohmann::ordered_json j = {
        {"event", "cancelled"},
        {"symbol", symbol},
        {"sequence", e.sequence},
        {"orderId", e.orderId},
        {"remainingQty", e.remainingQty},
        {"reason", static_cast<std::uint32_t>(e.reason)}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatModifiedJson(
    std::string_view symbol, const OrderModifiedEvent& e) {
    nlohmann::ordered_json j = {
        {"event", "modified"},
        {"symbol", symbol},
        {"sequence", e.sequence},
        {"orderId", e.orderId},
        {"oldPrice", e.oldPrice},
        {"newPrice", e.newPrice},
        {"oldQty", e.oldQty},
        {"newQty", e.newQty}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatRejectedJson(
    std::string_view symbol, const OrderRejectedEvent& e) {
    nlohmann::ordered_json j = {
        {"event", "rejected"},
        {"symbol", symbol},
        {"sequence", e.sequence},
        {"orderId", e.orderId},
        {"op", static_cast<std::uint32_t>(e.op)},
        {"reason", static_cast<std::uint32_t>(e.reason)}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatAuthOkJson(AccountId accountId) {
    nlohmann::ordered_json j = {
        {"event", "auth_ok"},
        {"accountId", accountId}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatPongJson() {
    nlohmann::ordered_json j = {
        {"event", "pong"}
    };
    return j.dump();
}

[[nodiscard]] inline std::string formatErrorJson(std::string_view msg) {
    nlohmann::ordered_json j = {
        {"event", "error"},
        {"msg", msg}
    };
    return j.dump();
}

} // namespace orderbook::router
