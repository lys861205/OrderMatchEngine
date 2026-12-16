#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#if defined(__linux__) || defined(__APPLE__)
#include <sys/mman.h>
#include <unistd.h>
#elif defined(_WIN32)
#include <windows.h>
#endif

namespace orderbook {

enum class BackingMode : std::uint8_t {
    None = 0,
    AlignedHeap = 1,
    MmapNormalOrThp = 2,
    MmapExplicitHugePage = 3
};

/**
 * @brief Lock all current and future virtual memory pages of this process into physical RAM
 *        to prevent swap-outs and major page faults on the matching hot path.
 *
 * - Linux: `mlockall(MCL_CURRENT | MCL_FUTURE)` (requires `CAP_IPC_LOCK` or sufficient `RLIMIT_MEMLOCK`).
 * - macOS / Windows: Per-region `mlock()` / `VirtualLock()` is applied inside `PrefaultedBuffer`;
 *   process-wide `mlockall` returns false where unsupported by the kernel.
 */
inline bool lockProcessMemory() noexcept {
#if defined(__linux__)
    return ::mlockall(MCL_CURRENT | MCL_FUTURE) == 0;
#else
    return false;
#endif
}

namespace detail {

[[nodiscard]] inline std::size_t systemPageSize() noexcept {
#if defined(__linux__) || defined(__APPLE__)
    const long ps = ::sysconf(_SC_PAGESIZE);
    return ps > 0 ? static_cast<std::size_t>(ps) : 4096U;
#elif defined(_WIN32)
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return si.dwPageSize > 0 ? static_cast<std::size_t>(si.dwPageSize) : 4096U;
#else
    return 4096U;
#endif
}

[[nodiscard]] constexpr std::size_t alignUp(std::size_t value, std::size_t alignment) noexcept {
    return (value + alignment - 1U) & ~(alignment - 1U);
}

/**
 * @brief Force physical page frame allocation and TLB population across `[bytes, bytes + size)`
 *        by writing every OS page and preventing compiler dead-store elimination.
 */
inline void prefaultPages(void* ptr, std::size_t byteSize) noexcept {
    if (ptr == nullptr || byteSize == 0) {
        return;
    }

    // Zero-initialize entire region (touches every cache line & faults in every backing page)
    std::memset(ptr, 0, byteSize);

    // Volatile page-stride touch + compiler memory barrier guarantees the compiler cannot
    // elide the page touches even under aggressive LTO / dead-store optimizations.
    const std::size_t stride = systemPageSize();
    auto* volatileBytes = static_cast<volatile std::uint8_t*>(ptr);
    for (std::size_t offset = 0; offset < byteSize; offset += stride) {
        volatileBytes[offset] = 0;
    }
    volatileBytes[byteSize - 1] = 0;

#if defined(__GNUC__) || defined(__clang__)
    asm volatile("" : : "r"(ptr) : "memory");
#endif
}

} // namespace detail

/**
 * @brief RAII contiguous memory buffer backed by HugePages / page-aligned `mmap`,
 *        eagerly pre-faulted into physical RAM and best-effort `mlock`-pinned at construction.
 *
 * Allocation Tiering:
 *  1. For large regions (>= 2 MB on Linux/macOS):
 *     - Linux: Tries explicit 2 MB `MAP_HUGETLB` first; falls back to 2 MB-aligned `mmap`
 *       with `MADV_HUGEPAGE` (Transparent HugePages) + `MADV_WILLNEED`.
 *     - macOS: Tries Mach superpage `VM_FLAGS_SUPERPAGE_SIZE_2MB` when available on x86_64,
 *       falling back to anonymous `mmap` + `MADV_WILLNEED`.
 *  2. For medium regions (>= 64 KB on POSIX):
 *     - Page-aligned anonymous `mmap` + `MADV_WILLNEED`.
 *  3. Fallback / small regions:
 *     - Cache-line / `alignof(T)` aligned heap allocation.
 *
 * In all tiers, every page is immediately written (pre-faulted), best-effort `mlock`-ed,
 * and default-initialized for `T[count]`.
 */
template <typename T>
class PrefaultedBuffer {
public:
    static constexpr std::size_t kHugePageBytes = 2ULL * 1024ULL * 1024ULL; // 2 MB
    static constexpr std::size_t kMmapThresholdBytes = 64ULL * 1024ULL;     // 64 KB
    static constexpr std::size_t kAlignment = alignof(T) > 64U ? alignof(T) : 64U;

    PrefaultedBuffer() noexcept = default;

    explicit PrefaultedBuffer(std::size_t count, bool attemptMlock = true) {
        allocate(count, attemptMlock);
    }

    ~PrefaultedBuffer() noexcept {
        reset();
    }

    PrefaultedBuffer(const PrefaultedBuffer&) = delete;
    PrefaultedBuffer& operator=(const PrefaultedBuffer&) = delete;

    PrefaultedBuffer(PrefaultedBuffer&& other) noexcept {
        moveFrom(std::move(other));
    }

    PrefaultedBuffer& operator=(PrefaultedBuffer&& other) noexcept {
        if (this != &other) {
            reset();
            moveFrom(std::move(other));
        }
        return *this;
    }

    [[nodiscard]] T* data() noexcept { return ptr_; }
    [[nodiscard]] const T* data() const noexcept { return ptr_; }

    [[nodiscard]] T& operator[](std::size_t idx) noexcept { return ptr_[idx]; }
    [[nodiscard]] const T& operator[](std::size_t idx) const noexcept { return ptr_[idx]; }

    [[nodiscard]] std::size_t size() const noexcept { return count_; }
    [[nodiscard]] std::size_t mappedBytes() const noexcept { return mappedBytes_; }
    [[nodiscard]] bool empty() const noexcept { return count_ == 0; }
    [[nodiscard]] bool isLocked() const noexcept { return locked_; }
    [[nodiscard]] BackingMode backingMode() const noexcept { return mode_; }
    [[nodiscard]] explicit operator bool() const noexcept { return ptr_ != nullptr; }

    /**
     * @brief Re-touch every page to warm dTLB entries right before entering a latency-critical loop.
     */
    void warmTlb() const noexcept {
        if (ptr_ == nullptr || mappedBytes_ == 0) {
            return;
        }
        const std::size_t stride = detail::systemPageSize();
        const auto* bytes = reinterpret_cast<const volatile std::uint8_t*>(ptr_);
        std::uint8_t sink = 0;
        for (std::size_t offset = 0; offset < mappedBytes_; offset += stride) {
            sink ^= bytes[offset];
        }
        (void)sink;
    }

    void reset() noexcept {
        if (ptr_ == nullptr) {
            return;
        }

        if constexpr (!std::is_trivially_destructible_v<T>) {
            for (std::size_t i = 0; i < count_; ++i) {
                std::destroy_at(&ptr_[i]);
            }
        }

#if defined(__linux__) || defined(__APPLE__)
        if (locked_) {
            (void)::munlock(rawPtr_, mappedBytes_);
        }
        if (mode_ == BackingMode::MmapExplicitHugePage || mode_ == BackingMode::MmapNormalOrThp) {
            (void)::munmap(rawPtr_, mappedBytes_);
        } else {
            ::operator delete(rawPtr_, std::align_val_t{kAlignment});
        }
#elif defined(_WIN32)
        if (locked_) {
            (void)::VirtualUnlock(rawPtr_, mappedBytes_);
        }
        ::operator delete(rawPtr_, std::align_val_t{kAlignment});
#else
        ::operator delete(rawPtr_, std::align_val_t{kAlignment});
#endif

        ptr_ = nullptr;
        rawPtr_ = nullptr;
        count_ = 0;
        mappedBytes_ = 0;
        mode_ = BackingMode::None;
        locked_ = false;
    }

private:
    void allocate(std::size_t count, bool attemptMlock) {
        if (count == 0) {
            return;
        }

        const std::size_t requestedBytes = count * sizeof(T);
        void* mem = nullptr;
        std::size_t allocBytes = 0;
        BackingMode chosenMode = BackingMode::AlignedHeap;

#if defined(__linux__)
        if (requestedBytes >= kHugePageBytes) {
            const std::size_t hugeLen = detail::alignUp(requestedBytes, kHugePageBytes);
            int hugeFlags = MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB;
#if defined(MAP_POPULATE)
            hugeFlags |= MAP_POPULATE;
#endif
            void* hugePtr = ::mmap(nullptr, hugeLen, PROT_READ | PROT_WRITE, hugeFlags, -1, 0);
            if (hugePtr != MAP_FAILED) {
                mem = hugePtr;
                allocBytes = hugeLen;
                chosenMode = BackingMode::MmapExplicitHugePage;
            }
        }

        if (mem == nullptr && requestedBytes >= kMmapThresholdBytes) {
            const std::size_t pageSize = detail::systemPageSize();
            // Over-allocate when >= 2 MB so we can align or advise THP cleanly if needed;
            // mmap is already OS-page aligned (>= 4096 >= kAlignment for 64B types).
            const std::size_t alignUnit = (requestedBytes >= kHugePageBytes) ? kHugePageBytes : pageSize;
            const std::size_t mapLen = detail::alignUp(requestedBytes, alignUnit);
            int flags = MAP_PRIVATE | MAP_ANONYMOUS;
#if defined(MAP_POPULATE)
            flags |= MAP_POPULATE;
#endif
            void* mptr = ::mmap(nullptr, mapLen, PROT_READ | PROT_WRITE, flags, -1, 0);
            if (mptr != MAP_FAILED) {
#if defined(MADV_HUGEPAGE)
                if (mapLen >= kHugePageBytes) {
                    (void)::madvise(mptr, mapLen, MADV_HUGEPAGE);
                }
#endif
#if defined(MADV_WILLNEED)
                (void)::madvise(mptr, mapLen, MADV_WILLNEED);
#endif
                mem = mptr;
                allocBytes = mapLen;
                chosenMode = BackingMode::MmapNormalOrThp;
            }
        }
#elif defined(__APPLE__)
        if (requestedBytes >= kMmapThresholdBytes) {
            void* mptr = MAP_FAILED;
            std::size_t mapLen = 0;

#if defined(VM_FLAGS_SUPERPAGE_SIZE_2MB) && defined(__x86_64__)
            if (requestedBytes >= kHugePageBytes) {
                const std::size_t superLen = detail::alignUp(requestedBytes, kHugePageBytes);
                mptr = ::mmap(nullptr, superLen, PROT_READ | PROT_WRITE,
                              MAP_PRIVATE | MAP_ANON, VM_FLAGS_SUPERPAGE_SIZE_2MB, 0);
                if (mptr != MAP_FAILED) {
                    mapLen = superLen;
                    chosenMode = BackingMode::MmapExplicitHugePage;
                }
            }
#endif
            if (mptr == MAP_FAILED) {
                const std::size_t pageSize = detail::systemPageSize();
                mapLen = detail::alignUp(requestedBytes, pageSize);
                mptr = ::mmap(nullptr, mapLen, PROT_READ | PROT_WRITE,
                              MAP_PRIVATE | MAP_ANON, -1, 0);
                if (mptr != MAP_FAILED) {
                    chosenMode = BackingMode::MmapNormalOrThp;
                }
            }

            if (mptr != MAP_FAILED) {
#if defined(MADV_WILLNEED)
                (void)::madvise(mptr, mapLen, MADV_WILLNEED);
#endif
                mem = mptr;
                allocBytes = mapLen;
            }
        }
#endif

        if (mem == nullptr) {
            allocBytes = detail::alignUp(requestedBytes, kAlignment);
            mem = ::operator new(allocBytes, std::align_val_t{kAlignment});
            chosenMode = BackingMode::AlignedHeap;
        }

        // 1. Eagerly pre-fault every physical page into RAM (eliminates lazy CoW zero-page faults)
        detail::prefaultPages(mem, allocBytes);

        // 2. Best-effort pin physical pages against swap eviction
        bool pinned = false;
        if (attemptMlock) {
#if defined(__linux__) || defined(__APPLE__)
            pinned = (::mlock(mem, allocBytes) == 0);
#elif defined(_WIN32)
            pinned = (::VirtualLock(mem, allocBytes) != 0);
#endif
        }

        T* typedPtr = static_cast<T*>(mem);
        // 3. Construct elements when T is not trivially default constructible.
        //    Note: When T has trivial/zero-initialized defaults (or aggregate zero members),
        //    skip redundant per-element zeroing if T is trivially default constructible;
        //    for structs with user-specified default member initializers, construct_at runs once at startup.
        if constexpr (!std::is_trivially_default_constructible_v<T>) {
            for (std::size_t i = 0; i < count; ++i) {
                std::construct_at(&typedPtr[i]);
            }
        }

        rawPtr_ = mem;
        ptr_ = typedPtr;
        count_ = count;
        mappedBytes_ = allocBytes;
        mode_ = chosenMode;
        locked_ = pinned;
    }

    void moveFrom(PrefaultedBuffer&& other) noexcept {
        rawPtr_ = std::exchange(other.rawPtr_, nullptr);
        ptr_ = std::exchange(other.ptr_, nullptr);
        count_ = std::exchange(other.count_, 0);
        mappedBytes_ = std::exchange(other.mappedBytes_, 0);
        mode_ = std::exchange(other.mode_, BackingMode::None);
        locked_ = std::exchange(other.locked_, false);
    }

    void* rawPtr_{nullptr};
    T* ptr_{nullptr};
    std::size_t count_{0};
    std::size_t mappedBytes_{0};
    BackingMode mode_{BackingMode::None};
    bool locked_{false};
};

} // namespace orderbook
