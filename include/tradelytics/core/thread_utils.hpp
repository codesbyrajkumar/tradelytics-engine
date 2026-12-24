#pragma once

#include <cstdint>

namespace tradelytics::core {

[[nodiscard]] std::uint32_t available_cpu_cores() noexcept;
[[nodiscard]] bool set_current_thread_affinity(int cpu_core) noexcept;

}