#pragma once

#include <cstddef>
#include <string_view>

namespace tradelytics::core {

inline constexpr std::size_t kCacheLineSize = 64;

[[nodiscard]] std::string_view engine_name() noexcept;
[[nodiscard]] std::string_view engine_version() noexcept;

}
