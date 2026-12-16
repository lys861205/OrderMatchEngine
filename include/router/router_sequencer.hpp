#pragma once

#include "common/types.hpp"
#include "router/json_codec.hpp"
#include "router/matching_shard.hpp"

#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace orderbook::router {

/**
 * @brief Routes incoming client commands by Symbol to MatchingShards and assigns
 *        monotonically increasing SequenceIds before lock-free SPSC ring dispatch.
 */
class RouterSequencer {
public:
    explicit RouterSequencer(std::size_t numShards = 2, int baseCpuCore = -1) {
        const std::size_t count = numShards > 0 ? numShards : 1;
        shards_.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            const int core = (baseCpuCore >= 0) ? (baseCpuCore + static_cast<int>(i)) : -1;
            shards_.push_back(std::make_unique<MatchingShard>(i, core));
        }
    }

    void pinShardToCore(std::size_t shardIndex, int cpuCore) noexcept {
        if (shardIndex < shards_.size()) {
            shards_[shardIndex]->setCpuCore(cpuCore);
        }
    }

    ~RouterSequencer() {
        stop();
    }

    RouterSequencer(const RouterSequencer&) = delete;
    RouterSequencer& operator=(const RouterSequencer&) = delete;

    void start() {
        for (auto& shard : shards_) {
            shard->start();
        }
    }

    void stop() {
        for (auto& shard : shards_) {
            shard->stop();
        }
    }

    void pinSymbolToShard(std::string_view symbol,
                          std::size_t shardIndex,
                          std::size_t initialOrderCapacity = 65536,
                          std::size_t initialLimitCapacity = 4096,
                          PriceLadderConfig ladderCfg = {}) {
        const std::size_t idx = shardIndex % shards_.size();
        const SymbolId symId = getOrCreateSymbolId(symbol);
        symbolToShard_[symId] = idx;
        shards_[idx]->preallocateSymbol(symId, initialOrderCapacity, initialLimitCapacity, ladderCfg);
    }

    [[nodiscard]] bool routeCommand(const ClientCommand& cmd) {
        if (cmd.op == "submit") {
            if (cmd.symbol.empty()) return false;
            return routeSubmit(cmd.symbol, OrderRequest{
                .orderId = cmd.orderId,
                .accountId = cmd.accountId,
                .side = cmd.side,
                .type = cmd.type,
                .price = cmd.price,
                .qty = cmd.qty,
                .tif = cmd.tif,
                .stp = cmd.stp
            });
        }
        if (cmd.op == "cancel") {
            return routeCancel(cmd.orderId, cmd.accountId, cmd.symbol);
        }
        if (cmd.op == "modify") {
            return routeModify(ModifyOrderRequest{
                .orderId = cmd.orderId,
                .accountId = cmd.accountId,
                .newPrice = cmd.price,
                .newQty = cmd.qty
            }, cmd.symbol);
        }
        return false;
    }

    [[nodiscard]] bool routeSubmit(std::string_view symbol, const OrderRequest& req) {
        const SymbolId symId = getOrCreateSymbolId(symbol);
        const std::size_t shardIdx = getShardForSymbol(symbol, symId);
        const SequenceId seq = ++nextSeq_;

        if (req.orderId != 0) {
            orderRoute_[req.orderId] = OrderRouteInfo{symId, shardIdx, req.accountId};
        }

        ShardCommand sc;
        sc.type = CommandType::Submit;
        sc.symbolId = symId;
        sc.routerSeq = seq;
        sc.accountId = req.accountId;
        sc.submit = req;

        shards_[shardIdx]->pushCommand(sc);
        return true;
    }

    [[nodiscard]] bool routeCancel(OrderId orderId, AccountId accountId, std::string_view symbol = {}) {
        SymbolId symId = 0;
        std::size_t shardIdx = 0;

        auto it = orderRoute_.find(orderId);
        if (it != orderRoute_.end()) {
            symId = it->second.symbolId;
            shardIdx = it->second.shardIndex;
            if (accountId == 0) {
                accountId = it->second.accountId;
            }
        } else if (!symbol.empty()) {
            symId = getOrCreateSymbolId(symbol);
            shardIdx = getShardForSymbol(symbol, symId);
        } else {
            return false;
        }

        ShardCommand sc;
        sc.type = CommandType::Cancel;
        sc.symbolId = symId;
        sc.routerSeq = ++nextSeq_;
        sc.accountId = accountId;
        sc.cancelOrderId = orderId;

        shards_[shardIdx]->pushCommand(sc);
        return true;
    }

    [[nodiscard]] bool routeModify(const ModifyOrderRequest& req, std::string_view symbol = {}) {
        SymbolId symId = 0;
        std::size_t shardIdx = 0;

        auto it = orderRoute_.find(req.orderId);
        if (it != orderRoute_.end()) {
            symId = it->second.symbolId;
            shardIdx = it->second.shardIndex;
        } else if (!symbol.empty()) {
            symId = getOrCreateSymbolId(symbol);
            shardIdx = getShardForSymbol(symbol, symId);
        } else {
            return false;
        }

        ShardCommand sc;
        sc.type = CommandType::Modify;
        sc.symbolId = symId;
        sc.routerSeq = ++nextSeq_;
        sc.accountId = req.accountId;
        sc.modify = req;

        shards_[shardIdx]->pushCommand(sc);
        return true;
    }

    template <typename Fn>
    std::size_t drainEvents(std::size_t maxPerShard, Fn&& fn) {
        std::size_t total = 0;
        for (auto& shard : shards_) {
            total += shard->drainEvents(maxPerShard, [this, &fn](const ShardEvent& se) {
                cleanupRouteIfTerminal(se);
                fn(se);
            });
        }
        return total;
    }

    [[nodiscard]] std::string_view symbolName(SymbolId id) const noexcept {
        if (id == 0 || id > idToSymbol_.size()) return {};
        return idToSymbol_[id - 1];
    }

    [[nodiscard]] std::size_t shardCount() const noexcept { return shards_.size(); }
    [[nodiscard]] SequenceId currentSequence() const noexcept { return nextSeq_; }
    [[nodiscard]] std::size_t activeRouteCount() const noexcept { return orderRoute_.size(); }

    [[nodiscard]] std::size_t shardForSymbol(std::string_view symbol) {
        const SymbolId symId = getOrCreateSymbolId(symbol);
        return getShardForSymbol(symbol, symId);
    }

private:
    struct OrderRouteInfo {
        SymbolId symbolId{0};
        std::size_t shardIndex{0};
        AccountId accountId{0};
    };

    SymbolId getOrCreateSymbolId(std::string_view symbol) {
        auto it = symbolToId_.find(std::string(symbol));
        if (it != symbolToId_.end()) {
            return it->second;
        }
        const SymbolId newId = static_cast<SymbolId>(idToSymbol_.size() + 1);
        idToSymbol_.emplace_back(symbol);
        symbolToId_.emplace(std::string(symbol), newId);
        return newId;
    }

    std::size_t getShardForSymbol(std::string_view symbol, SymbolId symId) {
        auto it = symbolToShard_.find(symId);
        if (it != symbolToShard_.end()) {
            return it->second;
        }
        const std::size_t idx = std::hash<std::string_view>{}(symbol) % shards_.size();
        symbolToShard_.emplace(symId, idx);
        return idx;
    }

    void cleanupRouteIfTerminal(const ShardEvent& se) noexcept {
        if (se.event.type == EventType::Trade) {
            const TradeEvent& t = se.event.trade;
            if (t.makerRemainingQty == 0) {
                orderRoute_.erase(t.makerOrderId);
            }
            if (t.takerRemainingQty == 0) {
                orderRoute_.erase(t.takerOrderId);
            }
        } else if (se.event.type == EventType::OrderCancelled) {
            if (se.event.cancelled.reason != CancelReason::OrderReplaced) {
                orderRoute_.erase(se.event.cancelled.orderId);
            }
        }
    }

    std::vector<std::unique_ptr<MatchingShard>> shards_;
    std::unordered_map<std::string, SymbolId> symbolToId_;
    std::vector<std::string> idToSymbol_;
    std::unordered_map<SymbolId, std::size_t> symbolToShard_;
    std::unordered_map<OrderId, OrderRouteInfo> orderRoute_;
    SequenceId nextSeq_{0};
};

} // namespace orderbook::router
