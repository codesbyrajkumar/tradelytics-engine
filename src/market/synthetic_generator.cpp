#include "tradelytics/market/synthetic_generator.hpp"

#include <algorithm>
#include <stdexcept>

namespace tradelytics::market {

namespace {

inline constexpr Price kMinPrice = 10000;
inline constexpr Price kBaseInstrumentPrice = 1000000;
inline constexpr Price kInstrumentPriceStep = 250000;

}

SyntheticFeedGenerator::DeterministicRng::DeterministicRng(std::uint64_t seed) noexcept
    : state_(seed == 0U ? 0x9E3779B97F4A7C15ULL : seed) {}

std::uint64_t SyntheticFeedGenerator::DeterministicRng::next_u64() noexcept {
    state_ += 0x9E3779B97F4A7C15ULL;
    std::uint64_t z = state_;
    z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27U)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31U);
}

std::uint64_t SyntheticFeedGenerator::DeterministicRng::next_bounded(std::uint64_t bound) noexcept {
    if (bound <= 1U) {
        return 0U;
    }
    return next_u64() % bound;
}

SyntheticFeedGenerator::SyntheticFeedGenerator(const SyntheticFeedConfig& config)
    : config_(config),
      rng_(config.seed),
      instruments_(config.instrument_count) {
    if (config_.instrument_count == 0U) {
        throw std::invalid_argument("SyntheticFeedConfig instrument_count must be at least 1");
    }
    if (config_.burst_size == 0U) {
        config_.burst_size = 1U;
    }
    initialize_instruments();
}

void SyntheticFeedGenerator::initialize_instruments() noexcept {
    for (std::uint32_t i = 0U; i < config_.instrument_count; ++i) {
        const Price initial_mid =
            kBaseInstrumentPrice + static_cast<Price>(i) * kInstrumentPriceStep;
        const Price initial_half_spread =
            (config_.regime == MarketRegime::HighVolatility) ? 500 : 100;
        instruments_[i] = InstrumentState{
            i + 1U,
            initial_mid,
            initial_half_spread,
            initial_mid,
            500U + static_cast<Quantity>(i) * 50U,
            500U + static_cast<Quantity>(i) * 50U};
    }
}

bool SyntheticFeedGenerator::has_next() const noexcept {
    if (config_.message_count == 0U) {
        return true;
    }
    return produced_count_ < config_.message_count;
}

MarketMessage SyntheticFeedGenerator::next() noexcept {
    return next(core::monotonic_now_ns());
}

MarketMessage SyntheticFeedGenerator::next(core::TimestampNs ingest_timestamp_ns) noexcept {
    ++sequence_number_;
    ++produced_count_;

    const std::uint64_t clock_step_ns =
        (config_.regime == MarketRegime::Burst) ? 50U : 250U;
    synthetic_exchange_clock_ns_ += clock_step_ns;

    const std::size_t idx =
        static_cast<std::size_t>(rng_.next_bounded(instruments_.size()));
    InstrumentState& inst = instruments_[idx];

    const std::uint64_t max_step =
        (config_.regime == MarketRegime::HighVolatility) ? 2500U : 200U;
    const std::int64_t delta =
        static_cast<std::int64_t>(rng_.next_bounded(max_step * 2U + 1U)) -
        static_cast<std::int64_t>(max_step);

    inst.mid_price = std::max(kMinPrice + inst.half_spread, inst.mid_price + delta);

    const std::uint64_t spread_bound =
        (config_.regime == MarketRegime::HighVolatility) ? 800U : 150U;
    inst.half_spread =
        static_cast<Price>(50U + rng_.next_bounded(spread_bound));

    const Price bid_price = std::max(kMinPrice, inst.mid_price - inst.half_spread);
    const Price ask_price = std::max(bid_price + 10, inst.mid_price + inst.half_spread);

    const std::uint64_t qty_bound =
        (config_.regime == MarketRegime::HighVolatility) ? 5000U : 1500U;
    inst.bid_quantity = 10U + rng_.next_bounded(qty_bound);
    inst.ask_quantity = 10U + rng_.next_bounded(qty_bound);

    MarketMessage msg{};
    const bool emit_snapshot =
        (config_.snapshot_interval > 0U) &&
        ((sequence_number_ % config_.snapshot_interval) == 0U);

    if (emit_snapshot) {
        msg = make_snapshot(
            sequence_number_,
            synthetic_exchange_clock_ns_,
            ingest_timestamp_ns,
            inst.id,
            bid_price,
            ask_price,
            inst.last_trade_price,
            static_cast<std::uint32_t>(inst.bid_quantity),
            static_cast<std::uint32_t>(inst.ask_quantity));
    } else {
        const std::uint64_t trade_threshold =
            (config_.regime == MarketRegime::Burst) ? 45U : 30U;
        const bool emit_trade = rng_.next_bounded(100U) < trade_threshold;
        if (emit_trade) {
            ++trade_id_;
            const Side side = (rng_.next_bounded(2U) == 0U) ? Side::Buy : Side::Sell;
            const Price trade_price = (side == Side::Buy) ? ask_price : bid_price;
            const Quantity trade_qty = 1U + rng_.next_bounded(
                (config_.regime == MarketRegime::HighVolatility) ? 1000U : 250U);
            inst.last_trade_price = trade_price;
            msg = make_trade(
                sequence_number_,
                synthetic_exchange_clock_ns_,
                ingest_timestamp_ns,
                inst.id,
                trade_price,
                trade_qty,
                trade_id_,
                side);
        } else {
            msg = make_quote(
                sequence_number_,
                synthetic_exchange_clock_ns_,
                ingest_timestamp_ns,
                inst.id,
                bid_price,
                ask_price,
                inst.bid_quantity,
                inst.ask_quantity);
        }
    }

    msg.flags = static_cast<std::uint8_t>(msg.flags | kSyntheticMessageFlag);
    return msg;
}

std::uint64_t SyntheticFeedGenerator::inter_message_delay_ns() const noexcept {
    if (config_.target_rate_per_sec == 0U) {
        return 0U;
    }
    const std::uint64_t base_interval_ns =
        std::max<std::uint64_t>(1U, 1000000000ULL / config_.target_rate_per_sec);

    if (config_.regime == MarketRegime::Burst) {
        if (produced_count_ > 0U && (produced_count_ % config_.burst_size) == 0U) {
            return base_interval_ns * config_.burst_size;
        }
        return 0U;
    }

    return base_interval_ns;
}

std::uint64_t SyntheticFeedGenerator::produced_count() const noexcept {
    return produced_count_;
}

const SyntheticFeedConfig& SyntheticFeedGenerator::config() const noexcept {
    return config_;
}

void SyntheticFeedGenerator::reset() noexcept {
    rng_ = DeterministicRng(config_.seed);
    sequence_number_ = 0U;
    trade_id_ = 0U;
    produced_count_ = 0U;
    synthetic_exchange_clock_ns_ = 1000000000ULL;
    initialize_instruments();
}

}