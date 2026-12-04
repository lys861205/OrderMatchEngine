#include "consensus/raft_matching_node.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << "CHECK failed at " << __FILE__ << ":" << __LINE__       \
                      << ": " << #cond << "\n";                                  \
            std::abort();                                                        \
        }                                                                        \
    } while (false)

using namespace orderbook;
using namespace orderbook::consensus;
using namespace orderbook::router;

static RaftMatchingNode* findLeader(std::vector<std::unique_ptr<RaftMatchingNode>>& nodes) {
    for (auto& n : nodes) {
        if (n && n->isLeader()) {
            return n.get();
        }
    }
    return nullptr;
}

static ShardCommand makeSubmit(SymbolId symId, SequenceId seq, OrderRequest req) {
    ShardCommand cmd;
    cmd.type = CommandType::Submit;
    cmd.symbolId = symId;
    cmd.routerSeq = seq;
    cmd.accountId = req.accountId;
    cmd.submit = req;
    return cmd;
}

static ShardCommand makeModify(SymbolId symId, SequenceId seq, ModifyOrderRequest req) {
    ShardCommand cmd;
    cmd.type = CommandType::Modify;
    cmd.symbolId = symId;
    cmd.routerSeq = seq;
    cmd.accountId = req.accountId;
    cmd.modify = req;
    return cmd;
}

int main() {
    const std::vector<PeerEndpoint> peers = {
        {1, "127.0.0.1:29101"},
        {2, "127.0.0.1:29102"},
        {3, "127.0.0.1:29103"}
    };

    std::vector<std::unique_ptr<RaftMatchingNode>> nodes;
    for (std::size_t i = 0; i < peers.size(); ++i) {
        auto node = std::make_unique<RaftMatchingNode>();
        const int port = 29101 + static_cast<int>(i);
        CHECK(node->start(peers[i].id, peers[i].endpoint, port, peers, 40, 120, 250));
        nodes.push_back(std::move(node));
    }
    for (auto& node : nodes) {
        CHECK(node->waitInitialized(5000));
    }

    // 1. Wait for initial Leader election
    RaftMatchingNode* leader = nullptr;
    for (int i = 0; i < 200; ++i) {
        leader = findLeader(nodes);
        if (leader != nullptr) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    CHECK(leader != nullptr);
    const int initialLeaderId = leader->serverId();

    constexpr SymbolId kBtcSym = 1;

    // 2. Propose Sell 10 @ 10000, Buy 4 @ 10000 (match!), Modify #1 qty -> 3
    CHECK(leader->proposeCommand(
        makeSubmit(kBtcSym, 1, {1, 10, Side::Sell, OrderType::Limit, 10000, 10})));
    CHECK(leader->proposeCommand(
        makeSubmit(kBtcSym, 2, {2, 20, Side::Buy, OrderType::Limit, 10000, 4})));
    CHECK(leader->proposeCommand(
        makeModify(kBtcSym, 3, {1, 10, 10000, 3})));

    // Drain events on Leader & verify Followers stayed silent
    std::vector<ShardEvent> leaderEvents;
    leader->drainEvents(64, [&](const ShardEvent& se) { leaderEvents.push_back(se); });

    std::size_t tradeCount = 0;
    std::size_t modCount = 0;
    for (const auto& se : leaderEvents) {
        if (se.event.type == EventType::Trade) {
            ++tradeCount;
            CHECK(se.event.trade.makerOrderId == 1);
            CHECK(se.event.trade.takerOrderId == 2);
            CHECK(se.event.trade.qty == 4);
            CHECK(se.event.trade.makerRemainingQty == 6);
        } else if (se.event.type == EventType::OrderModified) {
            ++modCount;
            CHECK(se.event.modified.orderId == 1);
            CHECK(se.event.modified.newQty == 3);
        }
    }
    CHECK(tradeCount == 1);
    CHECK(modCount == 1);

    // Wait for Followers to replicate and apply up to Leader's commit index
    const auto targetIdx = leader->lastCommitIndex();
    for (auto& n : nodes) {
        if (n.get() == leader) continue;
        for (int w = 0; w < 100 && n->lastCommitIndex() < targetIdx; ++w) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        CHECK(n->lastCommitIndex() >= targetIdx);
        CHECK(n->bestAsk(kBtcSym) == 10000);
        CHECK(n->activeOrderCount(kBtcSym) == 1);

        // Followers must not emit duplicate events
        std::size_t followerEmitted = 0;
        n->drainEvents(64, [&](const ShardEvent&) { ++followerEmitted; });
        CHECK(followerEmitted == 0);
    }

    // 3. Failover: shut down initial Leader and wait for remaining 2 nodes to elect a new Leader
    for (auto& n : nodes) {
        if (n && n->serverId() == initialLeaderId) {
            n->stop();
            n.reset();
            break;
        }
    }

    RaftMatchingNode* newLeader = nullptr;
    for (int i = 0; i < 300; ++i) {
        newLeader = findLeader(nodes);
        if (newLeader != nullptr) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    CHECK(newLeader != nullptr);
    CHECK(newLeader->serverId() != initialLeaderId);

    // 4. Propose Buy 3 @ 10000 on the NEW Leader -> must match replicated resting order #1!
    CHECK(newLeader->proposeCommand(
        makeSubmit(kBtcSym, 4, {3, 30, Side::Buy, OrderType::Limit, 10000, 3})));

    std::vector<ShardEvent> newLeaderEvents;
    newLeader->drainEvents(64, [&](const ShardEvent& se) { newLeaderEvents.push_back(se); });

    bool sawFailoverTrade = false;
    for (const auto& se : newLeaderEvents) {
        if (se.event.type == EventType::Trade) {
            sawFailoverTrade = true;
            CHECK(se.event.trade.makerOrderId == 1);
            CHECK(se.event.trade.takerOrderId == 3);
            CHECK(se.event.trade.qty == 3);
            CHECK(se.event.trade.makerRemainingQty == 0);
        }
    }
    CHECK(sawFailoverTrade);
    CHECK(newLeader->activeOrderCount(kBtcSym) == 0);

    for (auto& n : nodes) {
        if (n) n->stop();
    }

    std::cout << "NuRaft 3-node cluster & failover integration test passed!\n";
    return 0;
}
