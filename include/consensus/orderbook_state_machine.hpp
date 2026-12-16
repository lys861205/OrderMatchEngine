#pragma once

#include "common/ring_buffer.hpp"
#include "common/types.hpp"
#include "libnuraft/nuraft.hxx"
#include "orderbook/order_book.hpp"
#include "router/matching_shard.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <optional>
#include <unordered_map>

namespace orderbook::consensus {

/**
 * @brief NuRaft state machine hosting deterministic OrderBooks per SymbolId.
 *
 * - Both Leader and Followers apply committed ShardCommands in identical order.
 * - Only when emitEnabled_ is true (Leader) are events pushed to outputRing_.
 * - Followers run silently (NoOpListener) so hot-standby memory state stays 100% synced.
 */
class OrderBookStateMachine : public nuraft::state_machine {
public:
    static constexpr std::size_t kOutputRingCapacity = 65536;

    OrderBookStateMachine() = default;
    ~OrderBookStateMachine() override = default;

    static nuraft::ptr<nuraft::buffer> encodeCommand(const router::ShardCommand& cmd) {
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(sizeof(router::ShardCommand));
        std::memcpy(buf->data_begin(), &cmd, sizeof(router::ShardCommand));
        buf->pos(0);
        return buf;
    }

    static router::ShardCommand decodeCommand(nuraft::buffer& buf) {
        router::ShardCommand cmd;
        std::memcpy(&cmd, buf.data_begin(), sizeof(router::ShardCommand));
        return cmd;
    }

    void setEmitEnabled(bool enabled) noexcept {
        emitEnabled_.store(enabled, std::memory_order_release);
    }

    [[nodiscard]] bool emitEnabled() const noexcept {
        return emitEnabled_.load(std::memory_order_acquire);
    }

    nuraft::ptr<nuraft::buffer> pre_commit(const nuraft::ulong /*log_idx*/,
                                           nuraft::buffer& /*data*/) override {
        return nullptr;
    }

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx,
                                       nuraft::buffer& data) override {
        const router::ShardCommand cmd = decodeCommand(data);
        applyCommand(cmd);
        lastCommittedIdx_.store(log_idx, std::memory_order_release);

        nuraft::ptr<nuraft::buffer> ret = nuraft::buffer::alloc(sizeof(nuraft::ulong));
        nuraft::buffer_serializer bs(ret);
        bs.put_u64(log_idx);
        return ret;
    }

    void commit_config(const nuraft::ulong log_idx,
                       nuraft::ptr<nuraft::cluster_config>& /*new_conf*/) override {
        lastCommittedIdx_.store(log_idx, std::memory_order_release);
    }

    nuraft::ulong last_commit_index() override {
        return lastCommittedIdx_.load(std::memory_order_acquire);
    }

    nuraft::ptr<nuraft::snapshot> last_snapshot() override {
        std::lock_guard<std::mutex> lock(snapMutex_);
        return lastSnapshot_;
    }

    void create_snapshot(nuraft::snapshot& s,
                         nuraft::async_result<bool>::handler_type& when_done) override {
        {
            std::lock_guard<std::mutex> lock(snapMutex_);
            nuraft::ptr<nuraft::buffer> snpBuf = s.serialize();
            lastSnapshot_ = nuraft::snapshot::deserialize(*snpBuf);
        }
        nuraft::ptr<std::exception> except(nullptr);
        bool ret = true;
        when_done(ret, except);
    }

    int read_logical_snp_obj(nuraft::snapshot& /*s*/,
                             void*& /*user_snp_ctx*/,
                             nuraft::ulong /*obj_id*/,
                             nuraft::ptr<nuraft::buffer>& data_out,
                             bool& is_last_obj) override {
        data_out = nuraft::buffer::alloc(0);
        is_last_obj = true;
        return 0;
    }

    void save_logical_snp_obj(nuraft::snapshot& /*s*/,
                              nuraft::ulong& obj_id,
                              nuraft::buffer& /*data*/,
                              bool /*is_first_obj*/,
                              bool /*is_last_obj*/) override {
        ++obj_id;
    }

    bool apply_snapshot(nuraft::snapshot& s) override {
        std::lock_guard<std::mutex> lock(snapMutex_);
        nuraft::ptr<nuraft::buffer> snpBuf = s.serialize();
        lastSnapshot_ = nuraft::snapshot::deserialize(*snpBuf);
        return true;
    }

    template <typename Fn>
    std::size_t drainEvents(std::size_t maxCount, Fn&& fn) {
        return outputRing_.popBatch(maxCount, std::forward<Fn>(fn));
    }

    [[nodiscard]] std::optional<Price> bestBid(SymbolId symId) const {
        std::lock_guard<std::mutex> lock(bookMutex_);
        auto it = books_.find(symId);
        if (it == books_.end()) return std::nullopt;
        return it->second.bestBid();
    }

    [[nodiscard]] std::optional<Price> bestAsk(SymbolId symId) const {
        std::lock_guard<std::mutex> lock(bookMutex_);
        auto it = books_.find(symId);
        if (it == books_.end()) return std::nullopt;
        return it->second.bestAsk();
    }

    [[nodiscard]] std::size_t activeOrderCount(SymbolId symId) const {
        std::lock_guard<std::mutex> lock(bookMutex_);
        auto it = books_.find(symId);
        if (it == books_.end()) return 0;
        return it->second.activeOrderCount();
    }

private:
    class OutputRingListener {
    public:
        OutputRingListener(SpscRingBuffer<router::ShardEvent, kOutputRingCapacity>& out,
                           SymbolId symbolId,
                           AccountId accountId) noexcept
            : out_(out), symbolId_(symbolId), accountId_(accountId) {}

        void onOrderAccepted(const OrderAcceptedEvent& e) noexcept {
            out_.push(router::ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onTrade(const TradeEvent& e) noexcept {
            out_.push(router::ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderCancelled(const OrderCancelledEvent& e) noexcept {
            out_.push(router::ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderModified(const OrderModifiedEvent& e) noexcept {
            out_.push(router::ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

        void onOrderRejected(const OrderRejectedEvent& e) noexcept {
            out_.push(router::ShardEvent{symbolId_, accountId_, OrderBookEvent{e}});
        }

    private:
        SpscRingBuffer<router::ShardEvent, kOutputRingCapacity>& out_;
        SymbolId symbolId_;
        AccountId accountId_;
    };

    void applyCommand(const router::ShardCommand& cmd) {
        std::lock_guard<std::mutex> lock(bookMutex_);
        auto [it, inserted] = books_.try_emplace(cmd.symbolId, 65536, 4096);
        (void)inserted;
        OrderBook& book = it->second;

        if (emitEnabled_.load(std::memory_order_acquire)) {
            OutputRingListener listener(outputRing_, cmd.symbolId, cmd.accountId);
            dispatchToBook(book, cmd, listener);
        } else {
            NoOpListener silent;
            dispatchToBook(book, cmd, silent);
        }
    }

    template <OrderBookListener Listener>
    static void dispatchToBook(OrderBook& book, const router::ShardCommand& cmd, Listener& listener) {
        switch (cmd.type) {
            case router::CommandType::Submit:
                book.submitOrder(cmd.submit, listener);
                break;
            case router::CommandType::Cancel:
                book.cancelOrder(cmd.cancelOrderId, cmd.accountId, listener);
                break;
            case router::CommandType::Modify:
                book.modifyOrder(cmd.modify, listener);
                break;
        }
    }

    mutable std::mutex bookMutex_;
    std::unordered_map<SymbolId, OrderBook> books_;
    SpscRingBuffer<router::ShardEvent, kOutputRingCapacity> outputRing_;
    std::atomic<bool> emitEnabled_{false};
    std::atomic<nuraft::ulong> lastCommittedIdx_{0};

    std::mutex snapMutex_;
    nuraft::ptr<nuraft::snapshot> lastSnapshot_;
};

} // namespace orderbook::consensus
