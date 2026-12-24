#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/types.hpp"

namespace tradelytics::market {

inline constexpr std::uint8_t kSyntheticMessageFlag = 0x01U;

enum class MarketRegime : std::uint8_t {
    Normal = 0,
    HighVolatility = 1,
    Burst = 2
};

[[nodiscard]] constexpr std::string_view to_string(MarketRegime regime) noexcept {
    switch (regime) {
        case MarketRegime::Normal:
            return "Normal";
        case MarketRegime::HighVolatility:
            return "HighVolatility";
        case MarketRegime::Burst:
            return "Burst";
        default:
            return "Unknown";
    }
}

[[nodiscard]] constexpr bool is_synthetic_message(const MarketMessage& msg) noexcept {
    return (msg.flags & kSyntheticMessageFlag) != 0U;
}

struct SyntheticFeedConfig {
    std::uint64_t seed{42U};
    std::uint32_t instrument_count{4U};
    std::uint64_t message_count{100000U};
    std::uint64_t target_rate_per_sec{0U};
    MarketRegime regime{MarketRegime::Normal};
    std::uint64_t snapshot_interval{1000U};
    std::uint32_t burst_size{64U};
};

class SyntheticFeedGenerator {
public:
    explicit SyntheticFeedGenerator(const SyntheticFeedConfig& config);

    [[nodiscard]] bool has_next() const noexcept;
    [[nodiscard]] MarketMessage next(core::TimestampNs ingest_timestamp_ns) noexcept;
    [[nodiscard]] MarketMessage next() noexcept;

    [[nodiscard]] std::uint64_t inter_message_delay_ns() const noexcept;
    [[nodiscard]] std::uint64_t produced_count() const noexcept;
    [[nodiscard]] const SyntheticFeedConfig& config() const noexcept;

    void reset() noexcept;

private:
    struct InstrumentState {
        InstrumentId id{0U};
        Price mid_price{0};
        Price half_spread{0};
        Price last_trade_price{0};
        Quantity bid_quantity{0U};
        Quantity ask_quantity{0U};
    };

    class DeterministicRng {
    public:
        explicit DeterministicRng(std::uint64_t seed) noexcept;
        [[nodiscard]] std::uint64_t next_u64() noexcept;
        [[nodiscard]] std::uint64_t next_bounded(std::uint64_t bound) noexcept;

    private:
        std::uint64_t state_{0U};
    };

    void initialize_instruments() noexcept;

    SyntheticFeedConfig config_;
    DeterministicRng rng_;
    std::vector<InstrumentState> instruments_;
    SequenceNumber sequence_number_{0U};
    std::uint64_t trade_id_{0U};
    std::uint64_t produced_count_{0U};
    core::TimestampNs synthetic_exchange_clock_ns_{1000000000ULL};
};

}