#include "common/memory_prefault.hpp"
#include "consensus/raft_command_router.hpp"
#include "consensus/raft_matching_node.hpp"
#include "router/ws_gateway.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> gStop{false};

void handleSignal(int) {
    gStop.store(true, std::memory_order_release);
}

std::vector<orderbook::consensus::PeerEndpoint> parsePeers(const std::string& raw) {
    std::vector<orderbook::consensus::PeerEndpoint> peers;
    std::stringstream ss(raw);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (item.empty()) continue;
        const std::size_t at = item.find('@');
        if (at == std::string::npos) continue;
        const int id = std::stoi(item.substr(0, at));
        const std::string ep = item.substr(at + 1);
        peers.push_back({id, ep});
    }
    return peers;
}

void printUsage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "  --id <int>           Node server ID (default: 1)\n"
              << "  --raft-port <int>    Raft RPC listen port (default: 19101)\n"
              << "  --ws-port <int>      WebSocket listen port (default: 8080)\n"
              << "  --bind <ip>          Bind IP address (default: 127.0.0.1)\n"
              << "  --log-level <1..6>   NuRaft log level: 1=FATAL..6=TRACE (default: 3)\n"
              << "  --peers <list>       Comma-separated id@host:port list\n"
              << "                       e.g. 1@127.0.0.1:19101,2@127.0.0.1:19102,3@127.0.0.1:19103\n";
}

} // namespace

int main(int argc, char* argv[]) {
    std::cout << std::unitbuf;
    int nodeId = 1;
    int raftPort = 19101;
    std::uint16_t wsPort = 8080;
    int logLevel = 3;
    std::string bindIp = "127.0.0.1";
    std::string peersRaw;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            printUsage(argv[0]);
            return 0;
        } else if (arg == "--id" && i + 1 < argc) {
            nodeId = std::stoi(argv[++i]);
        } else if (arg == "--raft-port" && i + 1 < argc) {
            raftPort = std::stoi(argv[++i]);
        } else if (arg == "--ws-port" && i + 1 < argc) {
            wsPort = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--bind" && i + 1 < argc) {
            bindIp = argv[++i];
        } else if (arg == "--log-level" && i + 1 < argc) {
            logLevel = std::stoi(argv[++i]);
        } else if (arg == "--peers" && i + 1 < argc) {
            peersRaw = argv[++i];
        }
    }

    const std::string myEndpoint = bindIp + ":" + std::to_string(raftPort);
    std::vector<orderbook::consensus::PeerEndpoint> peers = parsePeers(peersRaw);
    if (peers.empty()) {
        peers.push_back({nodeId, myEndpoint});
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    (void)orderbook::lockProcessMemory();

    orderbook::consensus::RaftMatchingNode raftNode;
    if (!raftNode.start(nodeId, myEndpoint, raftPort, peers, 50, 150, 300, logLevel)) {
        std::cerr << "Failed to start NuRaft node " << nodeId << " on " << myEndpoint << "\n";
        return 1;
    }

    std::cout << "[Node " << nodeId << "] Raft listening on " << myEndpoint
              << " (cluster size=" << peers.size() << "), waiting for election...\n";

    while (!gStop.load(std::memory_order_acquire) && !raftNode.waitInitialized(200)) {
    }
    if (gStop.load(std::memory_order_acquire)) {
        raftNode.stop();
        return 0;
    }

    orderbook::consensus::RaftCommandRouter router(raftNode);
    orderbook::router::WsGatewayT<orderbook::consensus::RaftCommandRouter> gateway(router);
    if (!gateway.start(wsPort, bindIp.c_str())) {
        std::cerr << "[Node " << nodeId << "] Failed to start WebSocket gateway on "
                  << bindIp << ":" << wsPort << "\n";
        raftNode.stop();
        return 1;
    }

    bool wasLeader = raftNode.isLeader();
    int lastLeaderId = raftNode.leaderId();
    std::cout << "[Node " << nodeId << "] Initialized! Role="
              << (wasLeader ? "LEADER" : "FOLLOWER")
              << " (leaderId=" << lastLeaderId << ")"
              << " | ws://" << bindIp << ":" << gateway.port() << "\n";

    while (!gStop.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        const bool nowLeader = raftNode.isLeader();
        const int nowLeaderId = raftNode.leaderId();
        if (nowLeader != wasLeader || nowLeaderId != lastLeaderId) {
            wasLeader = nowLeader;
            lastLeaderId = nowLeaderId;
            std::cout << "[Node " << nodeId << "] Role="
                      << (nowLeader ? "LEADER" : "FOLLOWER")
                      << " (leaderId=" << nowLeaderId << ")\n";
        }
    }

    std::cout << "[Node " << nodeId << "] Shutting down...\n";
    gateway.stop();
    raftNode.stop();
    return 0;
}
