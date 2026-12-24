#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>

#include <gtest/gtest.h>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/mutex_ring_buffer.hpp"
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

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
inline constexpr bool kUnderSanitizer = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
inline constexpr bool kUnderSanitizer = true;
#else
inline constexpr bool kUnderSanitizer = false;
#endif
#else
inline constexpr bool kUnderSanitizer = false;
#endif

std::uint64_t hash_message(const MarketMessage& msg) noexcept {
    std::uint64_t h = msg.sequence_number;
    h ^= (static_cast<std::uint64_t>(msg.instrument_id) << 32U);
    h ^= static_cast<std::uint64_t>(msg.payload.trade.price);
    h ^= (msg.payload.trade.quantity << 13U);
    h ^= (msg.payload.trade.trade_id >> 7U);
    return h;
}

TEST(ConcurrencyStressTest, SpscHighVolumeFifoAndChecksumIntegrity) {
    constexpr std::uint64_t kCount = kUnderSanitizer ? 200000U : 2000000U;
    SpscRingBuffer<MarketMessage> queue(1024U);
    std::atomic<bool> stop_flag{false};

    std::uint64_t producer_xor = 0U;
    std::uint64_t consumer_xor = 0U;
    std::uint64_t order_errors = 0U;
    std::uint64_t received = 0U;

    std::thread producer([&]() {
        for (std::uint64_t seq = 1U; seq <= kCount; ++seq) {
            const MarketMessage msg = make_trade(
                seq,
                seq * 100U,
                seq * 100U + 5U,
                static_cast<InstrumentId>((seq % 16U) + 1U),
                to_fixed_price(100.0) + static_cast<Price>((seq * 17U) % 50000U),
                (seq % 1000U) + 1U,
                seq ^ 0xA5A5A5A5ULL,
                (seq % 2U == 0U) ? Side::Buy : Side::Sell);

            producer_xor ^= hash_message(msg);
            const PushResult res =
                queue.push_with_policy(msg, BackpressurePolicy::SpinWait, stop_flag);
            if (!res.pushed) {
                break;
            }
        }
    });

    std::thread consumer([&]() {
        MarketMessage out{};
        for (std::uint64_t expected = 1U; expected <= kCount; ++expected) {
            while (!queue.try_pop(out)) {
                cpu_relax();
            }
            ++received;
            if (out.sequence_number != expected) {
                ++order_errors;
            }
            consumer_xor ^= hash_message(out);
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(received, kCount);
    EXPECT_EQ(order_errors, 0U);
    EXPECT_EQ(consumer_xor, producer_xor);
    EXPECT_TRUE(queue.empty());
}

TEST(ConcurrencyStressTest, SpscMinimumCapacityExtremeWraparound) {
    constexpr std::uint64_t kCount = kUnderSanitizer ? 50000U : 300000U;
    SpscRingBuffer<std::uint64_t> queue(2U);
    std::atomic<bool> stop_flag{false};
    std::uint64_t mismatches = 0U;
    std::uint64_t retries = 0U;

    std::thread producer([&]() {
        for (std::uint64_t i = 1U; i <= kCount; ++i) {
            const PushResult res =
                queue.push_with_policy(i, BackpressurePolicy::SpinWait, stop_flag);
            retries += res.retries;
            if (!res.pushed) {
                break;
            }
        }
    });

    std::thread consumer([&]() {
        std::uint64_t value = 0U;
        for (std::uint64_t expected = 1U; expected <= kCount; ++expected) {
            while (!queue.try_pop(value)) {
                cpu_relax();
            }
            if (value != expected) {
                ++mismatches;
            }
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(mismatches, 0U);
    EXPECT_TRUE(queue.empty());
    EXPECT_GE(retries, 0U);
}

TEST(ConcurrencyStressTest, SpscAndMutexPipelinesProduceIdenticalAnalytics) {
    constexpr std::uint64_t kCount = kUnderSanitizer ? 40000U : 200000U;

    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 1337U;
    feed_cfg.instrument_count = 8U;
    feed_cfg.message_count = kCount;
    feed_cfg.regime = MarketRegime::HighVolatility;
    feed_cfg.snapshot_interval = 1000U;

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 2048U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::SpinWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::BusySpin;

    SyntheticFeedGenerator gen_spsc(feed_cfg);
    MarketDataPipeline<SpscRingBuffer> spsc_pipe(pipe_cfg);
    MicrostructureEngine spsc_analytics(16U);

    const PipelineStats spsc_stats = spsc_pipe.run(
        gen_spsc,
        [&spsc_analytics](const MarketMessage& msg, TimestampNs) noexcept {
            spsc_analytics.on_message(msg);
        });

    SyntheticFeedGenerator gen_mutex(feed_cfg);
    MarketDataPipeline<MutexRingBuffer> mutex_pipe(pipe_cfg);
    MicrostructureEngine mutex_analytics(16U);

    const PipelineStats mutex_stats = mutex_pipe.run(
        gen_mutex,
        [&mutex_analytics](const MarketMessage& msg, TimestampNs) noexcept {
            mutex_analytics.on_message(msg);
        });

    EXPECT_EQ(spsc_stats.messages_decoded, kCount);
    EXPECT_EQ(mutex_stats.messages_decoded, kCount);
    EXPECT_EQ(spsc_stats.missing_messages, 0U);
    EXPECT_EQ(mutex_stats.missing_messages, 0U);
    EXPECT_EQ(spsc_stats.decode_errors, 0U);
    EXPECT_EQ(mutex_stats.decode_errors, 0U);

    for (InstrumentId id = 1U; id <= feed_cfg.instrument_count; ++id) {
        const InstrumentAnalytics& a = spsc_analytics.instrument(id);
        const InstrumentAnalytics& b = mutex_analytics.instrument(id);

        EXPECT_EQ(a.total_messages, b.total_messages);
        EXPECT_EQ(a.trade_count, b.trade_count);
        EXPECT_EQ(a.quote_count, b.quote_count);
        EXPECT_EQ(a.snapshot_count, b.snapshot_count);
        EXPECT_EQ(a.total_traded_volume, b.total_traded_volume);
        EXPECT_EQ(a.best_bid, b.best_bid);
        EXPECT_EQ(a.best_ask, b.best_ask);
        EXPECT_DOUBLE_EQ(a.vwap(), b.vwap());
        EXPECT_DOUBLE_EQ(a.microprice(), b.microprice());
        EXPECT_DOUBLE_EQ(a.order_book_imbalance(), b.order_book_imbalance());
    }
}

TEST(ConcurrencyStressTest, BurstRegimeLosslessUnderSmallQueueBackpressure) {
    constexpr std::uint64_t kCount = kUnderSanitizer ? 30000U : 150000U;

    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 4040U;
    feed_cfg.instrument_count = 4U;
    feed_cfg.message_count = kCount;
    feed_cfg.regime = MarketRegime::Burst;
    feed_cfg.burst_size = 128U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 64U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::SpinWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::BusySpin;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);
    const PipelineStats stats = pipeline.run(generator);

    EXPECT_EQ(stats.messages_generated, kCount);
    EXPECT_EQ(stats.messages_pushed, kCount);
    EXPECT_EQ(stats.messages_dropped, 0U);
    EXPECT_EQ(stats.messages_decoded, kCount);
    EXPECT_EQ(stats.sequence_gaps, 0U);
    EXPECT_EQ(stats.missing_messages, 0U);
    EXPECT_EQ(stats.duplicate_messages, 0U);
    EXPECT_EQ(stats.out_of_order_messages, 0U);
}

TEST(ConcurrencyStressTest, RepeatedGracefulShutdownLifecycleStress) {
    constexpr std::uint32_t kCycles = kUnderSanitizer ? 10U : 25U;

    for (std::uint32_t cycle = 0U; cycle < kCycles; ++cycle) {
        SyntheticFeedConfig feed_cfg{};
        feed_cfg.seed = 500U + cycle;
        feed_cfg.instrument_count = 4U;
        feed_cfg.message_count = 0U;

        SyntheticFeedGenerator generator(feed_cfg);

        PipelineConfig pipe_cfg{};
        pipe_cfg.queue_capacity = 256U;
        pipe_cfg.backpressure_policy = BackpressurePolicy::YieldWait;
        pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::Yield;

        MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);

        std::thread stopper([&pipeline, cycle]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(2U + (cycle % 4U)));
            pipeline.request_stop();
        });

        const PipelineStats stats = pipeline.run(generator);
        stopper.join();

        EXPECT_TRUE(pipeline.stop_requested());
        EXPECT_EQ(stats.messages_popped, stats.messages_pushed);
        EXPECT_EQ(stats.messages_decoded, stats.messages_pushed);
        EXPECT_EQ(stats.decode_errors, 0U);
        EXPECT_EQ(stats.missing_messages, 0U);
        EXPECT_EQ(stats.duplicate_messages, 0U);
        EXPECT_EQ(stats.out_of_order_messages, 0U);
    }
}

TEST(ConcurrencyStressTest, AllProducerConsumerWaitStrategyCombinationsAreLossless) {
    constexpr std::uint64_t kCount = kUnderSanitizer ? 15000U : 60000U;
    constexpr std::array<BackpressurePolicy, 2> kPushPolicies{
        BackpressurePolicy::SpinWait,
        BackpressurePolicy::YieldWait};
    constexpr std::array<ConsumerWaitStrategy, 2> kWaitStrategies{
        ConsumerWaitStrategy::BusySpin,
        ConsumerWaitStrategy::Yield};

    for (const BackpressurePolicy push_policy : kPushPolicies) {
        for (const ConsumerWaitStrategy wait_strategy : kWaitStrategies) {
            SyntheticFeedConfig feed_cfg{};
            feed_cfg.seed = 777U;
            feed_cfg.instrument_count = 4U;
            feed_cfg.message_count = kCount;

            SyntheticFeedGenerator generator(feed_cfg);

            PipelineConfig pipe_cfg{};
            pipe_cfg.queue_capacity = 128U;
            pipe_cfg.backpressure_policy = push_policy;
            pipe_cfg.consumer_wait_strategy = wait_strategy;

            MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);
            const PipelineStats stats = pipeline.run(generator);

            EXPECT_EQ(stats.messages_decoded, kCount);
            EXPECT_EQ(stats.messages_dropped, 0U);
            EXPECT_EQ(stats.missing_messages, 0U);
            EXPECT_EQ(stats.decode_errors, 0U);
        }
    }
}

}