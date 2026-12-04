#pragma once

#include "consensus/orderbook_state_machine.hpp"
#include "consensus/raft_state_mgr.hpp"
#include "libnuraft/nuraft.hxx"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace orderbook::consensus {

/**
 * @brief Lightweight thread-safe NuRaft logger writing to stderr.
 *        Levels: 1=FATAL, 2=ERR, 3=WARN, 4=INFO, 5=DEBUG, 6=TRACE.
 */
class ConsoleRaftLogger : public nuraft::logger {
public:
    explicit ConsoleRaftLogger(int nodeId, int level = 3) noexcept
        : nodeId_(nodeId), level_(level) {}

    void set_level(int l) override { level_ = l; }
    int get_level() override { return level_; }

    void put_details(int level,
                     const char* source_file,
                     const char* func_name,
                     std::size_t line_number,
                     const std::string& log_line) override {
        if (level > level_) return;
        static constexpr const char* kLevels[] = {"NONE", "FATAL", "ERR", "WARN", "INFO", "DBG", "TRC"};
        const char* tag = (level >= 0 && level <= 6) ? kLevels[level] : "LOG";
        std::lock_guard<std::mutex> lock(mu_);
        std::cerr << "[NuRaft Node " << nodeId_ << "][" << tag << "] "
                  << source_file << ":" << line_number << " (" << func_name << "): "
                  << log_line << "\n";
    }

private:
    int nodeId_;
    int level_;
    std::mutex mu_;
};

/**
 * @brief High-level wrapper around a NuRaft consensus node hosting an OrderBookStateMachine.
 */
class RaftMatchingNode {
public:
    RaftMatchingNode() = default;
    ~RaftMatchingNode() { stop(); }

    RaftMatchingNode(const RaftMatchingNode&) = delete;
    RaftMatchingNode& operator=(const RaftMatchingNode&) = delete;

    bool start(int serverId,
               const std::string& myEndpoint,
               int listenPort,
               const std::vector<PeerEndpoint>& clusterPeers,
               int heartBeatIntervalMs = 50,
               int electionTimeoutLowerMs = 150,
               int electionTimeoutUpperMs = 300,
               int logLevel = 3) {
        serverId_ = serverId;
        logger_ = nuraft::cs_new<ConsoleRaftLogger>(serverId, logLevel);
        stateMachine_ = nuraft::cs_new<OrderBookStateMachine>();
        stateMgr_ = nuraft::cs_new<OrderMatchStateMgr>(serverId, myEndpoint, clusterPeers);

        nuraft::asio_service::options asioOpt;
        asioOpt.thread_pool_size_ = 2;

        nuraft::raft_params params;
        params.heart_beat_interval_ = heartBeatIntervalMs;
        params.election_timeout_lower_bound_ = electionTimeoutLowerMs;
        params.election_timeout_upper_bound_ = electionTimeoutUpperMs;
        params.reserved_log_items_ = 10000;
        params.snapshot_distance_ = 0; // Disable automatic snapshot in low-latency loop unless configured
        params.return_method_ = nuraft::raft_params::blocking;

        nuraft::raft_server::init_options initOpt;
        initOpt.raft_callback_ = [this](nuraft::cb_func::Type type,
                                        nuraft::cb_func::Param* /*param*/) -> nuraft::cb_func::ReturnCode {
            if (type == nuraft::cb_func::BecomeLeader) {
                stateMachine_->setEmitEnabled(true);
            } else if (type == nuraft::cb_func::BecomeFollower) {
                stateMachine_->setEmitEnabled(false);
            }
            return nuraft::cb_func::ReturnCode::Ok;
        };

        server_ = launcher_.init(
            stateMachine_,
            stateMgr_,
            logger_,
            listenPort,
            asioOpt,
            params,
            initOpt);

        if (!server_) return false;
        return true;
    }

    [[nodiscard]] bool waitInitialized(int timeoutMs = 5000) {
        if (!server_) return false;
        const int steps = timeoutMs / 10;
        for (int i = 0; i < steps && !server_->is_initialized(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if (server_->is_leader()) {
            stateMachine_->setEmitEnabled(true);
        }
        return server_->is_initialized();
    }

    void stop() {
        if (server_) {
            launcher_.shutdown(2);
            server_.reset();
        }
    }

    [[nodiscard]] bool isLeader() const noexcept {
        return server_ && server_->is_leader();
    }

    [[nodiscard]] int leaderId() const noexcept {
        return server_ ? server_->get_leader() : -1;
    }

    [[nodiscard]] int serverId() const noexcept { return serverId_; }

    [[nodiscard]] nuraft::ulong lastCommitIndex() const noexcept {
        return stateMachine_ ? stateMachine_->last_commit_index() : 0;
    }

    /**
     * @brief Propose a ShardCommand to the Raft cluster (must be called on Leader).
     *        Blocks until majority quorum commits the entry and OrderBook applies it.
     */
    [[nodiscard]] bool proposeCommand(const router::ShardCommand& cmd) {
        if (!server_ || !server_->is_leader()) {
            return false;
        }
        nuraft::ptr<nuraft::buffer> buf = OrderBookStateMachine::encodeCommand(cmd);
        auto res = server_->append_entries({buf});
        return res && res->get_accepted() && res->get_result_code() == nuraft::cmd_result_code::OK;
    }

    template <typename Fn>
    std::size_t drainEvents(std::size_t maxCount, Fn&& fn) {
        if (!stateMachine_) return 0;
        return stateMachine_->drainEvents(maxCount, std::forward<Fn>(fn));
    }

    [[nodiscard]] std::optional<Price> bestBid(SymbolId symId) const {
        return stateMachine_ ? stateMachine_->bestBid(symId) : std::nullopt;
    }

    [[nodiscard]] std::optional<Price> bestAsk(SymbolId symId) const {
        return stateMachine_ ? stateMachine_->bestAsk(symId) : std::nullopt;
    }

    [[nodiscard]] std::size_t activeOrderCount(SymbolId symId) const {
        return stateMachine_ ? stateMachine_->activeOrderCount(symId) : 0;
    }

private:
    int serverId_{0};
    nuraft::ptr<ConsoleRaftLogger> logger_;
    nuraft::raft_launcher launcher_;
    nuraft::ptr<OrderBookStateMachine> stateMachine_;
    nuraft::ptr<OrderMatchStateMgr> stateMgr_;
    nuraft::ptr<nuraft::raft_server> server_;
};

} // namespace orderbook::consensus
