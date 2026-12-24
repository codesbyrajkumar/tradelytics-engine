#pragma once

#include <cmath>
#include <cstdint>
#include <string_view>

namespace tradelytics::market {

using InstrumentId = std::uint32_t;
using SequenceNumber = std::uint64_t;
using Price = std::int64_t;
using Quantity = std::uint64_t;

inline constexpr std::int64_t kPriceScale = 10000;

enum class MessageType : std::uint8_t {
    Unknown = 0,
    Trade = 1,
    Quote = 2,
    Snapshot = 3
};

enum class Side : std::uint8_t {
    Unknown = 0,
    Buy = 1,
    Sell = 2
};

[[nodiscard]] inline Price to_fixed_price(double value) noexcept {
    return static_cast<Price>(std::llround(value * static_cast<double>(kPriceScale)));
}

[[nodiscard]] constexpr double to_double_price(Price fixed_price) noexcept {
    return static_cast<double>(fixed_price) / static_cast<double>(kPriceScale);
}

[[nodiscard]] constexpr std::string_view to_string(MessageType type) noexcept {
    switch (type) {
        case MessageType::Trade:
            return "Trade";
        case MessageType::Quote:
            return "Quote";
        case MessageType::Snapshot:
            return "Snapshot";
        case MessageType::Unknown:
        default:
            return "Unknown";
    }
}

[[nodiscard]] constexpr std::string_view to_string(Side side) noexcept {
    switch (side) {
        case Side::Buy:
            return "Buy";
        case Side::Sell:
            return "Sell";
        case Side::Unknown:
        default:
            return "Unknown";
    }
}

}