#pragma once

#include <cstdint>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/thread_policy.h>
#elif defined(_WIN32)
#include <windows.h>
#endif

namespace orderbook {

/**
 * @brief Pin the calling thread to a specific logical/physical CPU core.
 *
 * - Linux: Hard affinity via pthread_setaffinity_np (pair with kernel isolcpus).
 * - macOS: Best-effort cache-affinity tag via Mach thread_policy_set.
 * - Windows: Hard affinity via SetThreadAffinityMask.
 *
 * @return true if the OS accepted the affinity request, false otherwise.
 */
inline bool pinCurrentThreadToCore(int coreId) noexcept {
    if (coreId < 0) {
        return false;
    }

#if defined(__linux__)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(static_cast<std::size_t>(coreId), &cpuset);
    return ::pthread_setaffinity_np(::pthread_self(), sizeof(cpu_set_t), &cpuset) == 0;
#elif defined(__APPLE__)
    thread_affinity_policy_data_t policy{coreId + 1}; // 0 means no affinity
    const kern_return_t kr = ::thread_policy_set(
        ::mach_thread_self(),
        THREAD_AFFINITY_POLICY,
        reinterpret_cast<thread_policy_t>(&policy),
        THREAD_AFFINITY_POLICY_COUNT);
    return kr == KERN_SUCCESS;
#elif defined(_WIN32)
    if (coreId >= 64) return false;
    return ::SetThreadAffinityMask(::GetCurrentThread(), (1ULL << coreId)) != 0;
#else
    (void)coreId;
    return false;
#endif
}

[[nodiscard]] inline unsigned int hardwareConcurrency() noexcept {
    const unsigned int n = std::thread::hardware_concurrency();
    return n > 0 ? n : 1;
}

} // namespace orderbook
