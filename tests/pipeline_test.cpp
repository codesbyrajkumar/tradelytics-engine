#include <chrono>
#include <cstdint>
#include <thread>

#include <gtest/gtest.h>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/mutex_ring_buffer.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/core/thread_utils.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"
#include "tradelytics/pipeline/sequence_tracker.hpp"

namespace {

using namespace tradelytics::concurrency;
using namespace tradelytics::core;
using namespace tradelytics::market;
using namespace tradelytics::pipeline;

TEST(SequenceTrackerTest, DetectsInOrderGapsDuplicatesAndOutOfOrder) {
    SequenceTracker tracker{1U};

    const SequenceCheckResult r1 = tracker.on_sequence(1U);
    EXPECT_EQ(r1.status, SequenceStatus::Ok);
    EXPECT_EQ(r1.missing_count, 0U);

    const SequenceCheckResult r2 = tracker.on_sequence(2U);
    EXPECT_EQ(r2.status, SequenceStatus::Ok);

    const SequenceCheckResult r_dup = tracker.on_sequence(2U);
    EXPECT_EQ(r_dup.status, SequenceStatus::Duplicate);

    const SequenceCheckResult r_gap = tracker.on_sequence(6U);
    EXPECT_EQ(r_gap.status, SequenceStatus::Gap);
    EXPECT_EQ(r_gap.missing_count, 3U);

    const SequenceCheckResult r_ooo = tracker.on_sequence(4U);
    EXPECT_EQ(r_ooo.status, SequenceStatus::OutOfOrder);

    EXPECT_EQ(tracker.total_observed(), 5U);
    EXPECT_EQ(tracker.in_order_count(), 2U);
    EXPECT_EQ(tracker.gap_events(), 1U);
    EXPECT_EQ(tracker.missing_messages(), 3U);
    EXPECT_EQ(tracker.duplicate_messages(), 1U);
    EXPECT_EQ(tracker.out_of_order_messages(), 1U);
}

TEST(PipelineTest, SpscPipelineProcessesLosslessEndToEnd) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 42U;
    feed_cfg.instrument_count = 4U;
    feed_cfg.message_count = 50000U;
    feed_cfg.snapshot_interval = 1000U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 4096U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::SpinWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::BusySpin;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);

    std::uint64_t handler_count = 0U;
    std::uint64_t invalid_count = 0U;
    const PipelineStats stats = pipeline.run(
        generator,
        [&](const MarketMessage& msg, TimestampNs dequeued_ns) noexcept {
            ++handler_count;
            if (!is_valid_message(msg) || dequeued_ns < msg.ingest_timestamp_ns) {
                ++invalid_count;
            }
        });

    EXPECT_EQ(stats.messages_generated, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_encoded, feed_cfg.message_count);
    EXPECT_EQ(stats.encode_errors, 0U);
    EXPECT_EQ(stats.messages_pushed, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_dropped, 0U);
    EXPECT_EQ(stats.messages_popped, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_decoded, feed_cfg.message_count);
    EXPECT_EQ(stats.decode_errors, 0U);
    EXPECT_EQ(stats.sequence_gaps, 0U);
    EXPECT_EQ(stats.missing_messages, 0U);
    EXPECT_EQ(stats.duplicate_messages, 0U);
    EXPECT_EQ(stats.out_of_order_messages, 0U);
    EXPECT_EQ(handler_count, feed_cfg.message_count);
    EXPECT_EQ(invalid_count, 0U);
    EXPECT_GT(stats.elapsed_ns, 0U);
}

TEST(PipelineTest, MutexPipelineProcessesLosslessEndToEnd) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 77U;
    feed_cfg.instrument_count = 3U;
    feed_cfg.message_count = 25000U;
    feed_cfg.snapshot_interval = 500U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 2048U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::YieldWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::Yield;

    MarketDataPipeline<MutexRingBuffer> pipeline(pipe_cfg);
    const PipelineStats stats = pipeline.run(generator);

    EXPECT_EQ(stats.messages_generated, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_pushed, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_dropped, 0U);
    EXPECT_EQ(stats.messages_decoded, feed_cfg.message_count);
    EXPECT_EQ(stats.missing_messages, 0U);
    EXPECT_EQ(stats.decode_errors, 0U);
}

TEST(PipelineTest, DropNewestDetectsMessageLossViaSequenceGaps) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 99U;
    feed_cfg.instrument_count = 2U;
    feed_cfg.message_count = 1000U;
    feed_cfg.target_rate_per_sec = 200000U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 4U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::DropNewest;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::Yield;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);
    const PipelineStats stats = pipeline.run(
        generator,
        [](const MarketMessage&, TimestampNs) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        });

    EXPECT_EQ(stats.messages_generated, feed_cfg.message_count);
    EXPECT_EQ(stats.messages_pushed + stats.messages_dropped, stats.messages_encoded);
    EXPECT_EQ(stats.messages_popped, stats.messages_pushed);
    EXPECT_GT(stats.messages_dropped, 0U);
    EXPECT_GT(stats.sequence_gaps, 0U);
    EXPECT_GT(stats.missing_messages, 0U);
}

TEST(PipelineTest, GracefulShutdownStopsUnboundedStreamAndDrainsQueue) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 123U;
    feed_cfg.instrument_count = 2U;
    feed_cfg.message_count = 0U;

    SyntheticFeedGenerator generator(feed_cfg);

    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 1024U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::YieldWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::Yield;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);

    std::thread stopper([&pipeline]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        pipeline.request_stop();
    });

    const PipelineStats stats = pipeline.run(generator);
    stopper.join();

    EXPECT_TRUE(pipeline.stop_requested());
    EXPECT_GT(stats.messages_pushed, 0U);
    EXPECT_EQ(stats.messages_popped, stats.messages_pushed);
    EXPECT_EQ(stats.messages_decoded, stats.messages_pushed);
    EXPECT_EQ(stats.decode_errors, 0U);
    EXPECT_EQ(stats.missing_messages, 0U);
}

TEST(PipelineTest, ThreadUtilsReportsCoresAndHandlesAffinity) {
    EXPECT_GE(available_cpu_cores(), 1U);
    EXPECT_FALSE(set_current_thread_affinity(-1));
#if defined(__linux__)
    EXPECT_TRUE(set_current_thread_affinity(0));
#endif
}

}