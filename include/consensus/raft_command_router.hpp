#pragma once

#include "common/types.hpp"
#include "consensus/raft_matching_node.hpp"
#include "router/json_codec.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>

namespace orderbook::consensus {

/**
 * @brief Routes incoming ClientCommands into a NuRaft consensus node and
 *        provides symbol resolution + terminal order route cleanup.
 */
class RaftCommandRouter {
public:
    explicit RaftCommandRouter(RaftMatchingNode& node) noexcept
        : node_(node) {}

    [[nodiscard]] bool routeCommand(const router::ClientCommand& cmd) {
        if (!node_.isLeader()) {
            return false;
        }

        if (cmd.op == "submit") {
            if (cmd.symbol.empty()) return false;
            const SymbolId symId = registerSymbol(cmd.symbol);
            if (cmd.orderId != 0) {
                orderRoute_[cmd.orderId] = OrderRouteInfo{symId, cmd.accountId};
            }

            router::ShardCommand sc;
            sc.type = router::CommandType::Submit;
            sc.symbolId = symId;
            sc.routerSeq = ++nextSeq_;
            sc.accountId = cmd.accountId;
            sc.submit = OrderRequest{
                .orderId = cmd.orderId,
                .accountId = cmd.accountId,
                .side = cmd.side,
                .type = cmd.type,
                .price = cmd.price,
                .qty = cmd.qty,
                .tif = cmd.tif,
                .stp = cmd.stp
            };
            return node_.proposeCommand(sc);
        }

        if (cmd.op == "cancel") {
            SymbolId symId = 0;
            AccountId acct = cmd.accountId;
            auto it = orderRoute_.find(cmd.orderId);
            if (it != orderRoute_.end()) {
                symId = it->second.symbolId;
                if (acct == 0) acct = it->second.accountId;
            } else if (!cmd.symbol.empty()) {
                symId = registerSymbol(cmd.symbol);
            } else {
                return false;
            }

            router::ShardCommand sc;
            sc.type = router::CommandType::Cancel;
            sc.symbolId = symId;
            sc.routerSeq = ++nextSeq_;
            sc.accountId = acct;
            sc.cancelOrderId = cmd.orderId;
            return node_.proposeCommand(sc);
        }

        if (cmd.op == "modify") {
            SymbolId symId = 0;
            auto it = orderRoute_.find(cmd.orderId);
            if (it != orderRoute_.end()) {
                symId = it->second.symbolId;
            } else if (!cmd.symbol.empty()) {
                symId = registerSymbol(cmd.symbol);
            } else {
                return false;
            }

            router::ShardCommand sc;
            sc.type = router::CommandType::Modify;
            sc.symbolId = symId;
            sc.routerSeq = ++nextSeq_;
            sc.accountId = cmd.accountId;
            sc.modify = ModifyOrderRequest{
                .orderId = cmd.orderId,
                .accountId = cmd.accountId,
                .newPrice = cmd.price,
                .newQty = cmd.qty
            };
            return node_.proposeCommand(sc);
        }

        return false;
    }

    template <typename Fn>
    std::size_t drainEvents(std::size_t maxCount, Fn&& fn) {
        return node_.drainEvents(maxCount, [this, &fn](const router::ShardEvent& se) {
            cleanupRouteIfTerminal(se);
            fn(se);
        });
    }

    [[nodiscard]] std::string_view symbolName(SymbolId id) const noexcept {
        auto it = idToSymbol_.find(id);
        if (it == idToSymbol_.end()) return {};
        return it->second;
    }

    static SymbolId deterministicSymbolId(std::string_view symbol) noexcept {
        std::uint32_t hash = 2166136261U;
        for (unsigned char c : symbol) {
            hash ^= c;
            hash *= 16777619U;
        }
        return hash == 0 ? 1U : hash;
    }

private:
    struct OrderRouteInfo {
        SymbolId symbolId{0};
        AccountId accountId{0};
    };

    SymbolId registerSymbol(std::string_view symbol) {
        const SymbolId symId = deterministicSymbolId(symbol);
        idToSymbol_.try_emplace(symId, std::string(symbol));
        return symId;
    }

    void cleanupRouteIfTerminal(const router::ShardEvent& se) noexcept {
        if (se.event.type == EventType::Trade) {
            const TradeEvent& t = se.event.trade;
            if (t.makerRemainingQty == 0) orderRoute_.erase(t.makerOrderId);
            if (t.takerRemainingQty == 0) orderRoute_.erase(t.takerOrderId);
        } else if (se.event.type == EventType::OrderCancelled) {
            if (se.event.cancelled.reason != CancelReason::OrderReplaced) {
                orderRoute_.erase(se.event.cancelled.orderId);
            }
        }
    }

    RaftMatchingNode& node_;
    std::unordered_map<SymbolId, std::string> idToSymbol_;
    std::unordered_map<OrderId, OrderRouteInfo> orderRoute_;
    SequenceId nextSeq_{0};
};

} // namespace orderbook::consensus
