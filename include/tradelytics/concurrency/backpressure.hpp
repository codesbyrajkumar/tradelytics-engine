#pragma once

#include <cstdint>
#include <thread>

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#endif

namespace tradelytics::concurrency {

enum class BackpressurePolicy : std::uint8_t {
    DropNewest = 0,
    SpinWait = 1,
    YieldWait = 2
};

struct PushResult {
    bool pushed{false};
    std::uint64_t retries{0};
};

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
    _mm_pause();
#elif defined(__aarch64__) || defined(__arm__)
    asm volatile("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

}