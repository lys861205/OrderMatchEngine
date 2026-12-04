#pragma once

#include "libnuraft/nuraft.hxx"

#include <atomic>
#include <cstring>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace orderbook::consensus {

/**
 * @brief Thread-safe in-memory NuRaft log store.
 *        (Can be swapped with a file-backed WAL log store for disk persistence.)
 */
class InMemoryLogStore : public nuraft::log_store {
public:
    InMemoryLogStore()
        : startIdx_(1) {
        nuraft::ptr<nuraft::buffer> dummyBuf = nuraft::buffer::alloc(0);
        logs_[0] = nuraft::cs_new<nuraft::log_entry>(0, dummyBuf);
    }

    ~InMemoryLogStore() override = default;

    nuraft::ulong next_slot() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return startIdx_ + logs_.size() - 1;
    }

    nuraft::ulong start_index() const override {
        return startIdx_.load(std::memory_order_acquire);
    }

    nuraft::ptr<nuraft::log_entry> last_entry() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        const nuraft::ulong next = startIdx_ + logs_.size() - 1;
        auto it = logs_.find(next - 1);
        if (it == logs_.end()) {
            return makeDummy();
        }
        return makeClone(it->second);
    }

    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override {
        std::lock_guard<std::mutex> lock(mutex_);
        const nuraft::ulong idx = startIdx_ + logs_.size() - 1;
        logs_[idx] = makeClone(entry);
        return idx;
    }

    void write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = logs_.lower_bound(index);
        while (it != logs_.end()) {
            it = logs_.erase(it);
        }
        logs_[index] = makeClone(entry);
    }

    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
    log_entries(nuraft::ulong start, nuraft::ulong end) override {
        auto ret = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
        if (start >= end) return ret;
        ret->reserve(end - start);

        std::lock_guard<std::mutex> lock(mutex_);
        for (nuraft::ulong i = start; i < end; ++i) {
            auto it = logs_.find(i);
            if (it == logs_.end()) {
                return nullptr;
            }
            ret->push_back(makeClone(it->second));
        }
        return ret;
    }

    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = logs_.find(index);
        if (it == logs_.end()) {
            return nullptr;
        }
        return makeClone(it->second);
    }

    nuraft::ulong term_at(nuraft::ulong index) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = logs_.find(index);
        if (it == logs_.end()) {
            return 0;
        }
        return it->second->get_term();
    }

    nuraft::ptr<nuraft::buffer> pack(nuraft::ulong index, nuraft::int32 cnt) override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<nuraft::ptr<nuraft::buffer>> serialized;
        std::size_t totalSize = sizeof(nuraft::int32);

        for (nuraft::ulong i = index; i < index + static_cast<nuraft::ulong>(cnt); ++i) {
            auto it = logs_.find(i);
            if (it == logs_.end()) break;
            auto b = it->second->serialize();
            totalSize += sizeof(nuraft::int32) + b->size();
            serialized.push_back(b);
        }

        nuraft::ptr<nuraft::buffer> out = nuraft::buffer::alloc(totalSize);
        nuraft::buffer_serializer bs(out);
        bs.put_i32(static_cast<nuraft::int32>(serialized.size()));
        for (const auto& b : serialized) {
            bs.put_bytes(b->data_begin(), b->size());
        }
        return out;
    }

    void apply_pack(nuraft::ulong index, nuraft::buffer& pack) override {
        nuraft::buffer_serializer bs(pack);
        const nuraft::int32 cnt = bs.get_i32();
        std::lock_guard<std::mutex> lock(mutex_);
        for (nuraft::int32 i = 0; i < cnt; ++i) {
            std::size_t len = 0;
            void* raw = bs.get_bytes(len);
            nuraft::ptr<nuraft::buffer> b = nuraft::buffer::alloc(len);
            std::memcpy(b->data_begin(), raw, len);
            b->pos(0);
            logs_[index + static_cast<nuraft::ulong>(i)] = nuraft::log_entry::deserialize(*b);
        }
    }

    bool compact(nuraft::ulong last_log_index) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (last_log_index < startIdx_) return true;

        for (nuraft::ulong i = startIdx_; i <= last_log_index; ++i) {
            logs_.erase(i);
        }
        if (logs_.find(0) == logs_.end()) {
            nuraft::ptr<nuraft::buffer> dummyBuf = nuraft::buffer::alloc(0);
            logs_[0] = nuraft::cs_new<nuraft::log_entry>(0, dummyBuf);
        }
        startIdx_.store(last_log_index + 1, std::memory_order_release);
        return true;
    }

    bool flush() override {
        return true;
    }

private:
    static nuraft::ptr<nuraft::log_entry> makeDummy() {
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(0);
        return nuraft::cs_new<nuraft::log_entry>(0, buf);
    }

    static nuraft::ptr<nuraft::log_entry> makeClone(const nuraft::ptr<nuraft::log_entry>& src) {
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::clone(src->get_buf());
        return nuraft::cs_new<nuraft::log_entry>(
            src->get_term(), buf, src->get_val_type(), src->get_timestamp());
    }

    mutable std::mutex mutex_;
    std::map<nuraft::ulong, nuraft::ptr<nuraft::log_entry>> logs_;
    std::atomic<nuraft::ulong> startIdx_;
};

struct PeerEndpoint {
    int id{0};
    std::string endpoint; // e.g. "127.0.0.1:19101"
};

/**
 * @brief NuRaft state manager supporting multi-node cluster bootstrap.
 */
class OrderMatchStateMgr : public nuraft::state_mgr {
public:
    OrderMatchStateMgr(int serverId,
                       const std::string& myEndpoint,
                       const std::vector<PeerEndpoint>& initialCluster)
        : myId_(serverId),
          myEndpoint_(myEndpoint),
          logStore_(nuraft::cs_new<InMemoryLogStore>()) {
        mySrvConfig_ = nuraft::cs_new<nuraft::srv_config>(serverId, myEndpoint);
        savedConfig_ = nuraft::cs_new<nuraft::cluster_config>();

        if (initialCluster.empty()) {
            savedConfig_->get_servers().push_back(mySrvConfig_);
        } else {
            for (const auto& peer : initialCluster) {
                savedConfig_->get_servers().push_back(
                    nuraft::cs_new<nuraft::srv_config>(peer.id, peer.endpoint));
            }
        }
    }

    ~OrderMatchStateMgr() override = default;

    nuraft::ptr<nuraft::cluster_config> load_config() override {
        return savedConfig_;
    }

    void save_config(const nuraft::cluster_config& config) override {
        nuraft::ptr<nuraft::buffer> buf = config.serialize();
        savedConfig_ = nuraft::cluster_config::deserialize(*buf);
    }

    void save_state(const nuraft::srv_state& state) override {
        nuraft::ptr<nuraft::buffer> buf = state.serialize();
        savedState_ = nuraft::srv_state::deserialize(*buf);
    }

    nuraft::ptr<nuraft::srv_state> read_state() override {
        return savedState_;
    }

    nuraft::ptr<nuraft::log_store> load_log_store() override {
        return logStore_;
    }

    nuraft::int32 server_id() override {
        return myId_;
    }

    void system_exit(const int /*exit_code*/) override {}

private:
    int myId_;
    std::string myEndpoint_;
    nuraft::ptr<InMemoryLogStore> logStore_;
    nuraft::ptr<nuraft::srv_config> mySrvConfig_;
    nuraft::ptr<nuraft::cluster_config> savedConfig_;
    nuraft::ptr<nuraft::srv_state> savedState_;
};

} // namespace orderbook::consensus
