#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <set>
#include <stdexcept>

#include <gtest/gtest.h>

#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/protocol/binary_protocol.hpp"

namespace {

using namespace tradelytics::market;
using namespace tradelytics::protocol;

TEST(SyntheticGeneratorTest, RejectsZeroInstruments) {
    SyntheticFeedConfig cfg{};
    cfg.instrument_count = 0U;
    EXPECT_THROW(SyntheticFeedGenerator gen(cfg), std::invalid_argument);
}

TEST(SyntheticGeneratorTest, ProducesDeterministicSequenceForSameSeed) {
    SyntheticFeedConfig cfg{};
    cfg.seed = 123456U;
    cfg.instrument_count = 4U;
    cfg.message_count = 500U;
    cfg.snapshot_interval = 100U;

    SyntheticFeedGenerator gen_a(cfg);
    SyntheticFeedGenerator gen_b(cfg);

    for (std::uint64_t i = 0U; i < cfg.message_count; ++i) {
        const MarketMessage a = gen_a.next(1000U + i);
        const MarketMessage b = gen_b.next(1000U + i);

        EncodedFrame fa{};
        EncodedFrame fb{};
        ASSERT_TRUE(encode_frame(a, fa).ok());
        ASSERT_TRUE(encode_frame(b, fb).ok());
        ASSERT_EQ(fa.length, fb.length);
        EXPECT_EQ(std::memcmp(fa.bytes.data(), fb.bytes.data(), fa.length), 0);
    }
}

TEST(SyntheticGeneratorTest, DifferentSeedsDiverge) {
    SyntheticFeedConfig cfg_a{};
    cfg_a.seed = 1U;
    cfg_a.message_count = 50U;

    SyntheticFeedConfig cfg_b = cfg_a;
    cfg_b.seed = 2U;

    SyntheticFeedGenerator gen_a(cfg_a);
    SyntheticFeedGenerator gen_b(cfg_b);

    bool differed = false;
    for (std::uint64_t i = 0U; i < 50U; ++i) {
        const MarketMessage a = gen_a.next(5000U + i);
        const MarketMessage b = gen_b.next(5000U + i);
        if (a.instrument_id != b.instrument_id || a.type != b.type) {
            differed = true;
            break;
        }
    }
    EXPECT_TRUE(differed);
}

TEST(SyntheticGeneratorTest, MarksMessagesSyntheticValidAndStrictlySequenced) {
    SyntheticFeedConfig cfg{};
    cfg.seed = 77U;
    cfg.instrument_count = 5U;
    cfg.message_count = 1000U;
    cfg.snapshot_interval = 200U;

    SyntheticFeedGenerator gen(cfg);
    std::uint64_t expected_seq = 1U;

    while (gen.has_next()) {
        const MarketMessage msg = gen.next(10000U + expected_seq);
        EXPECT_TRUE(is_synthetic_message(msg));
        EXPECT_TRUE(is_valid_message(msg));
        EXPECT_EQ(msg.sequence_number, expected_seq);
        ++expected_seq;
    }

    EXPECT_EQ(gen.produced_count(), cfg.message_count);
}

TEST(SyntheticGeneratorTest, CoversMultipleInstrumentsAndAllMessageTypes) {
    SyntheticFeedConfig cfg{};
    cfg.seed = 99U;
    cfg.instrument_count = 4U;
    cfg.message_count = 2000U;
    cfg.snapshot_interval = 250U;

    SyntheticFeedGenerator gen(cfg);
    std::set<InstrumentId> seen_instruments;
    std::uint64_t trades = 0U;
    std::uint64_t quotes = 0U;
    std::uint64_t snapshots = 0U;

    while (gen.has_next()) {
        const MarketMessage msg = gen.next(1000U);
        seen_instruments.insert(msg.instrument_id);
        if (msg.type == MessageType::Trade) {
            ++trades;
        } else if (msg.type == MessageType::Quote) {
            ++quotes;
        } else if (msg.type == MessageType::Snapshot) {
            ++snapshots;
        }
    }

    EXPECT_EQ(seen_instruments.size(), 4U);
    EXPECT_GT(trades, 0U);
    EXPECT_GT(quotes, 0U);
    EXPECT_EQ(snapshots, 8U);
}

TEST(SyntheticGeneratorTest, HighVolatilityHasWiderSpreadsThanNormal) {
    auto avg_spread = [](MarketRegime regime) {
        SyntheticFeedConfig cfg{};
        cfg.seed = 555U;
        cfg.instrument_count = 2U;
        cfg.message_count = 4000U;
        cfg.regime = regime;
        cfg.snapshot_interval = 0U;

        SyntheticFeedGenerator gen(cfg);
        double total_spread = 0.0;
        std::uint64_t quote_count = 0U;
        while (gen.has_next()) {
            const MarketMessage msg = gen.next(1000U);
            if (msg.type == MessageType::Quote) {
                total_spread += static_cast<double>(
                    msg.payload.quote.ask_price - msg.payload.quote.bid_price);
                ++quote_count;
            }
        }
        return total_spread / static_cast<double>(quote_count);
    };

    const double normal_spread = avg_spread(MarketRegime::Normal);
    const double high_vol_spread = avg_spread(MarketRegime::HighVolatility);
    EXPECT_GT(high_vol_spread, normal_spread * 2.0);
}

TEST(SyntheticGeneratorTest, BurstRegimeProducesZeroDelayInsideBurstAndPauseAtBoundary) {
    SyntheticFeedConfig cfg{};
    cfg.seed = 11U;
    cfg.message_count = 20U;
    cfg.target_rate_per_sec = 100000U;
    cfg.regime = MarketRegime::Burst;
    cfg.burst_size = 4U;

    SyntheticFeedGenerator gen(cfg);
    for (std::uint32_t i = 1U; i <= 8U; ++i) {
        (void)gen.next(1000U);
        if ((i % 4U) == 0U) {
            EXPECT_GT(gen.inter_message_delay_ns(), 0U);
        } else {
            EXPECT_EQ(gen.inter_message_delay_ns(), 0U);
        }
    }
}

TEST(SyntheticGeneratorTest, ResetReproducesIdenticalStream) {
    SyntheticFeedConfig cfg{};
    cfg.seed = 2026U;
    cfg.message_count = 5U;

    SyntheticFeedGenerator gen(cfg);
    std::array<MarketMessage, 5> first_run{};
    for (std::size_t i = 0U; i < 5U; ++i) {
        first_run[i] = gen.next(500U + i);
    }
    EXPECT_FALSE(gen.has_next());

    gen.reset();
    EXPECT_TRUE(gen.has_next());
    EXPECT_EQ(gen.produced_count(), 0U);

    for (std::size_t i = 0U; i < 5U; ++i) {
        const MarketMessage second = gen.next(500U + i);
        EXPECT_EQ(second.sequence_number, first_run[i].sequence_number);
        EXPECT_EQ(second.instrument_id, first_run[i].instrument_id);
        EXPECT_EQ(second.type, first_run[i].type);
    }
}

}