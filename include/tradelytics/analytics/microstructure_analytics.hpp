#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/types.hpp"

namespace tradelytics::analytics {

struct InstrumentAnalytics {
    market::InstrumentId instrument_id{0U};
    bool has_quote{false};
    bool has_trade{false};
    market::Price best_bid{0};
    market::Price best_ask{0};
    market::Quantity best_bid_quantity{0U};
    market::Quantity best_ask_quantity{0U};
    market::Price last_trade_price{0};
    std::uint64_t trade_count{0U};
    std::uint64_t quote_count{0U};
    std::uint64_t snapshot_count{0U};
    std::uint64_t total_messages{0U};
    std::uint64_t total_traded_volume{0U};
    long double cumulative_notional_fixed{0.0L};

    [[nodiscard]] market::Price spread_fixed() const noexcept;
    [[nodiscard]] double spread() const noexcept;
    [[nodiscard]] double midprice() const noexcept;
    [[nodiscard]] double relative_spread() const noexcept;
    [[nodiscard]] double microprice() const noexcept;
    [[nodiscard]] double order_book_imbalance() const noexcept;
    [[nodiscard]] double vwap() const noexcept;
};

struct GlobalAnalyticsSummary {
    std::uint64_t total_messages{0U};
    std::uint64_t total_trades{0U};
    std::uint64_t total_quotes{0U};
    std::uint64_t total_snapshots{0U};
    std::uint64_t total_traded_volume{0U};
    std::uint64_t ignored_messages{0U};
    std::size_t active_instruments{0U};
    double message_rate_per_sec{0.0};
};

class MicrostructureEngine {
public:
    explicit MicrostructureEngine(std::size_t max_instrument_id = 64U);

    void on_message(const market::MarketMessage& msg) noexcept;
    void reset() noexcept;

    [[nodiscard]] bool has_instrument(market::InstrumentId instrument_id) const noexcept;
    [[nodiscard]] const InstrumentAnalytics& instrument(
        market::InstrumentId instrument_id) const;
    [[nodiscard]] std::vector<InstrumentAnalytics> active_instruments() const;

    [[nodiscard]] std::uint64_t total_messages() const noexcept;
    [[nodiscard]] std::uint64_t total_trades() const noexcept;
    [[nodiscard]] std::uint64_t total_traded_volume() const noexcept;
    [[nodiscard]] std::uint64_t ignored_messages() const noexcept;

    [[nodiscard]] double message_rate_per_sec(core::TimestampNs elapsed_ns) const noexcept;
    [[nodiscard]] GlobalAnalyticsSummary summary(core::TimestampNs elapsed_ns) const noexcept;

private:
    std::vector<InstrumentAnalytics> instruments_;
    std::uint64_t total_messages_{0U};
    std::uint64_t total_trades_{0U};
    std::uint64_t total_quotes_{0U};
    std::uint64_t total_snapshots_{0U};
    std::uint64_t total_traded_volume_{0U};
    std::uint64_t ignored_messages_{0U};
};

}