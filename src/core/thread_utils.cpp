#include "tradelytics/core/thread_utils.hpp"

#include <cstddef>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace tradelytics::core {

std::uint32_t available_cpu_cores() noexcept {
    const unsigned int cores = std::thread::hardware_concurrency();
    return cores == 0U ? 1U : static_cast<std::uint32_t>(cores);
}

bool set_current_thread_affinity(int cpu_core) noexcept {
    if (cpu_core < 0) {
        return false;
    }
#if defined(__linux__)
    if (cpu_core >= CPU_SETSIZE) {
        return false;
    }
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(static_cast<std::size_t>(cpu_core), &cpuset);
    return pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset) == 0;
#else
    return false;
#endif
}

}