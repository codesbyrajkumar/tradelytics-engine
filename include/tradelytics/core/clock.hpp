#pragma once

#include <chrono>
#include <cstdint>

namespace tradelytics::core {

using TimestampNs = std::uint64_t;

[[nodiscard]] inline TimestampNs monotonic_now_ns() noexcept {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<TimestampNs>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

}