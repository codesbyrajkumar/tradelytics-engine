#include <stdexcept>

#include <gtest/gtest.h>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"

namespace {

using namespace tradelytics::analytics;
using namespace tradelytics::concurrency;
using namespace tradelytics::core;
using namespace tradelytics::market;
using namespace tradelytics::pipeline;

TEST(MicrostructureAnalyticsTest, RejectsZeroMaxInstrumentIdAndStartsEmpty) {
    EXPECT_THROW(MicrostructureEngine invalid(0U), std::invalid_argument);

    MicrostructureEngine engine(16U);
    EXPECT_EQ(engine.total_messages(), 0U);
    EXPECT_EQ(engine.total_trades(), 0U);
    EXPECT_EQ(engine.total_traded_volume(), 0U);
    EXPECT_FALSE(engine.has_instrument(1U));
    EXPECT_DOUBLE_EQ(engine.message_rate_per_sec(1000000000ULL), 0.0);
}

TEST(MicrostructureAnalyticsTest, ComputesTopOfBookSpreadMidMicropriceAndImbalance) {
    MicrostructureEngine engine(8U);

    const MarketMessage quote = make_quote(
        1U, 1000U, 1010U, 1U, to_fixed_price(100.00), to_fixed_price(100.20), 300U, 100U);
    engine.on_message(quote);

    ASSERT_TRUE(engine.has_instrument(1U));
    const InstrumentAnalytics& m = engine.instrument(1U);

    EXPECT_EQ(m.best_bid, to_fixed_price(100.00));
    EXPECT_EQ(m.best_ask, to_fixed_price(100.20));
    EXPECT_EQ(m.spread_fixed(), to_fixed_price(0.20));
    EXPECT_NEAR(m.spread(), 0.20, 1e-9);
    EXPECT_NEAR(m.midprice(), 100.10, 1e-9);
    EXPECT_NEAR(m.relative_spread(), 0.20 / 100.10, 1e-9);
    EXPECT_NEAR(m.microprice(), 100.15, 1e-9);
    EXPECT_NEAR(m.order_book_imbalance(), 0.50, 1e-9);
}

TEST(MicrostructureAnalyticsTest, ComputesVwapTradeCountAndVolumeAccurately) {
    MicrostructureEngine engine(8U);

    engine.on_message(
        make_trade(1U, 100U, 110U, 2U, to_fixed_price(50.00), 100U, 1U, Side::Buy));
    engine.on_message(
        make_trade(2U, 200U, 210U, 2U, to_fixed_price(52.00), 300U, 2U, Side::Sell));

    const InstrumentAnalytics& m = engine.instrument(2U);
    EXPECT_EQ(m.trade_count, 2U);
    EXPECT_EQ(m.total_traded_volume, 400U);
    EXPECT_EQ(m.last_trade_price, to_fixed_price(52.00));
    EXPECT_NEAR(m.vwap(), 51.50, 1e-9);
}

TEST(MicrostructureAnalyticsTest, SnapshotUpdatesTopOfBookWithoutInflatingTradeVolume) {
    MicrostructureEngine engine(8U);

    engine.on_message(make_snapshot(
        1U, 100U, 110U, 3U, to_fixed_price(200.00), to_fixed_price(200.50),
        to_fixed_price(200.25), 500U, 500U));

    const InstrumentAnalytics& m = engine.instrument(3U);
    EXPECT_EQ(m.snapshot_count, 1U);
    EXPECT_EQ(m.trade_count, 0U);
    EXPECT_EQ(m.total_traded_volume, 0U);
    EXPECT_EQ(m.last_trade_price, to_fixed_price(200.25));
    EXPECT_NEAR(m.midprice(), 200.25, 1e-9);
    EXPECT_NEAR(m.microprice(), 200.25, 1e-9);
    EXPECT_NEAR(m.order_book_imbalance(), 0.0, 1e-9);
}

TEST(MicrostructureAnalyticsTest, IsolatesMultipleInstrumentsAndComputesRate) {
    MicrostructureEngine engine(8U);

    engine.on_message(
        make_quote(1U, 10U, 20U, 1U, to_fixed_price(10.0), to_fixed_price(10.5), 100U, 100U));
    engine.on_message(
        make_trade(2U, 20U, 30U, 2U, to_fixed_price(20.0), 50U, 1U, Side::Buy));
    engine.on_message(
        make_trade(3U, 30U, 40U, 1U, to_fixed_price(10.5), 25U, 2U, Side::Buy));

    const GlobalAnalyticsSummary sum = engine.summary(500000000ULL);
    EXPECT_EQ(sum.total_messages, 3U);
    EXPECT_EQ(sum.total_trades, 2U);
    EXPECT_EQ(sum.total_quotes, 1U);
    EXPECT_EQ(sum.total_traded_volume, 75U);
    EXPECT_EQ(sum.active_instruments, 2U);
    EXPECT_NEAR(sum.message_rate_per_sec, 6.0, 1e-9);
    EXPECT_DOUBLE_EQ(engine.message_rate_per_sec(0U), 0.0);
    EXPECT_EQ(engine.active_instruments().size(), 2U);
}

TEST(MicrostructureAnalyticsTest, IgnoresOutOfBoundsAndUnknownMessages) {
    MicrostructureEngine engine(4U);

    engine.on_message(MarketMessage{});
    engine.on_message(
        make_trade(1U, 10U, 20U, 99U, to_fixed_price(10.0), 10U, 1U, Side::Buy));

    EXPECT_EQ(engine.total_messages(), 0U);
    EXPECT_EQ(engine.ignored_messages(), 2U);
    EXPECT_THROW((void)engine.instrument(0U), std::out_of_range);
    EXPECT_THROW((void)engine.instrument(5U), std::out_of_range);
}

TEST(MicrostructureAnalyticsTest, ResetClearsAllCounters) {
    MicrostructureEngine engine(4U);
    engine.on_message(
        make_trade(1U, 10U, 20U, 1U, to_fixed_price(100.0), 10U, 1U, Side::Buy));
    ASSERT_EQ(engine.total_messages(), 1U);

    engine.reset();
    EXPECT_EQ(engine.total_messages(), 0U);
    EXPECT_EQ(engine.total_trades(), 0U);
    EXPECT_FALSE(engine.has_instrument(1U));
}

TEST(MicrostructureAnalyticsTest, IntegratesWithMultithreadedSpscPipeline) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 2026U;
    feed_cfg.instrument_count = 4U;
    feed_cfg.message_count = 20000U;
    feed_cfg.snapshot_interval = 500U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 4096U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::SpinWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::BusySpin;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);
    MicrostructureEngine analytics(16U);

    const PipelineStats stats = pipeline.run(
        generator,
        [&analytics](const MarketMessage& msg, TimestampNs) noexcept {
            analytics.on_message(msg);
        });

    const GlobalAnalyticsSummary sum = analytics.summary(stats.elapsed_ns);
    EXPECT_EQ(stats.messages_decoded, feed_cfg.message_count);
    EXPECT_EQ(sum.total_messages, feed_cfg.message_count);
    EXPECT_EQ(sum.ignored_messages, 0U);
    EXPECT_EQ(sum.active_instruments, 4U);
    EXPECT_GT(sum.total_trades, 0U);
    EXPECT_GT(sum.total_traded_volume, 0U);
    EXPECT_GT(sum.message_rate_per_sec, 0.0);
}

}