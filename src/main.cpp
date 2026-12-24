#include <atomic>
#include <cstddef>
#include <iostream>

#include "tradelytics/core/version.hpp"

int main() {
    std::cout << tradelytics::core::engine_name() << " v"
              << tradelytics::core::engine_version() << '\n';
    std::cout << "std::atomic<std::size_t> lock-free: "
              << std::boolalpha
              << std::atomic<std::size_t>::is_always_lock_free << '\n';
    return 0;
}
