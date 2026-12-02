#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <utility>
#include <vector>

namespace orderbook {

/**
 * @brief Pre-allocated chunked object pool with O(1) allocate/deallocate and pointer stability.
 *
 * Eliminates malloc/free on the matching hot path while keeping all previously
 * allocated pointers valid even if additional slabs are allocated.
 */
template <typename T>
class ObjectPool {
public:
    explicit ObjectPool(std::size_t initialCapacity = 65536, std::size_t chunkCapacity = 65536)
        : chunkCapacity_(chunkCapacity > 0 ? chunkCapacity : 65536) {
        allocateChunk(initialCapacity > 0 ? initialCapacity : chunkCapacity_);
    }

    ~ObjectPool() {
        // Note: OrderBook returns all live nodes before destruction or relies on trivial/safe cleanup.
        // We track live objects via in-use count only if needed; here T is trivially destructible
        // or explicitly destroyed on deallocate().
    }

    ObjectPool(const ObjectPool&) = delete;
    ObjectPool& operator=(const ObjectPool&) = delete;
    ObjectPool(ObjectPool&&) = delete;
    ObjectPool& operator=(ObjectPool&&) = delete;

    template <typename... Args>
    [[nodiscard]] T* allocate(Args&&... args) {
        if (freeHead_ == nullptr) [[unlikely]] {
            allocateChunk(chunkCapacity_);
        }
        Slot* slot = freeHead_;
        freeHead_ = slot->nextFree;
        ++inUse_;
        return std::construct_at(reinterpret_cast<T*>(&slot->storage), std::forward<Args>(args)...);
    }

    void deallocate(T* ptr) noexcept {
        if (ptr == nullptr) [[unlikely]] {
            return;
        }
        std::destroy_at(ptr);
        Slot* slot = reinterpret_cast<Slot*>(ptr);
        slot->nextFree = freeHead_;
        freeHead_ = slot;
        --inUse_;
    }

    [[nodiscard]] std::size_t inUse() const noexcept { return inUse_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return totalCapacity_; }

private:
    union alignas(alignof(T) > alignof(void*) ? alignof(T) : alignof(void*)) Slot {
        std::byte storage[sizeof(T)];
        Slot* nextFree;
    };

    void allocateChunk(std::size_t count) {
        auto chunk = std::make_unique<Slot[]>(count);
        for (std::size_t i = 0; i + 1 < count; ++i) {
            chunk[i].nextFree = &chunk[i + 1];
        }
        chunk[count - 1].nextFree = freeHead_;
        freeHead_ = &chunk[0];
        totalCapacity_ += count;
        chunks_.push_back(std::move(chunk));
    }

    std::size_t chunkCapacity_;
    std::size_t totalCapacity_{0};
    std::size_t inUse_{0};
    Slot* freeHead_{nullptr};
    std::vector<std::unique_ptr<Slot[]>> chunks_;
};

} // namespace orderbook
