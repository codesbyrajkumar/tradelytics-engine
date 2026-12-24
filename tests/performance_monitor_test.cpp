#include <cstdint>
#include <string>

#include <gtest/gtest.h>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/benchmarking/performance_monitor.hpp"
#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"

namespace {

using namespace tradelytics::analytics;
using namespace tradelytics::benchmarking;
using namespace tradelytics::concurrency;
using namespace tradelytics::core;
using namespace tradelytics::market;
using namespace tradelytics::pipeline;

TEST(PerformanceMonitorTest, EmptyLatencyRecorderReturnsZeroStats) {
    LatencyRecorder recorder(100U);
    const LatencyStats stats = recorder.compute_stats();

    EXPECT_EQ(stats.total_observations, 0U);
    EXPECT_EQ(stats.sample_count, 0U);
    EXPECT_EQ(stats.min_ns, 0U);
    EXPECT_EQ(stats.max_ns, 0U);
    EXPECT_DOUBLE_EQ(stats.mean_ns, 0.0);
    EXPECT_EQ(stats.p50_ns, 0U);
    EXPECT_EQ(stats.p999_ns, 0U);
}

TEST(PerformanceMonitorTest, ComputesExactPercentilesAndSummaryStats) {
    LatencyRecorder recorder(1000U);
    for (std::uint64_t v = 1U; v <= 1000U; ++v) {
        recorder.record(v);
    }

    const LatencyStats stats = recorder.compute_stats();
    EXPECT_EQ(stats.total_observations, 1000U);
    EXPECT_EQ(stats.sample_count, 1000U);
    EXPECT_EQ(stats.min_ns, 1U);
    EXPECT_EQ(stats.max_ns, 1000U);
    EXPECT_DOUBLE_EQ(stats.mean_ns, 500.5);
    EXPECT_EQ(stats.p50_ns, 500U);
    EXPECT_EQ(stats.p90_ns, 900U);
    EXPECT_EQ(stats.p95_ns, 950U);
    EXPECT_EQ(stats.p99_ns, 990U);
    EXPECT_EQ(stats.p999_ns, 999U);
}

TEST(PerformanceMonitorTest, RespectsMaxSampleCapAndStrideWithoutLosingExactMinMaxMean) {
    LatencyRecorder recorder(10U, 2U);
    for (std::uint64_t v = 10U; v <= 100U; v += 10U) {
        recorder.record(v);
    }

    const LatencyStats stats = recorder.compute_stats();
    EXPECT_EQ(stats.total_observations, 10U);
    EXPECT_EQ(stats.sample_count, 5U);
    EXPECT_EQ(stats.min_ns, 10U);
    EXPECT_EQ(stats.max_ns, 100U);
    EXPECT_DOUBLE_EQ(stats.mean_ns, 55.0);

    recorder.reset();
    EXPECT_EQ(recorder.total_observations(), 0U);
    EXPECT_EQ(recorder.sample_count(), 0U);
}

TEST(PerformanceMonitorTest, SeparatesQueueTransitAndEndToEndLatenciesAndGuardsUnderflow) {
    PerformanceMonitor monitor(100U);
    monitor.on_message_processed(1000U, 1200U, 1500U);
    monitor.on_message_processed(2000U, 1900U, 1950U);

    const LatencyStats transit = monitor.queue_transit_recorder().compute_stats();
    const LatencyStats e2e = monitor.end_to_end_recorder().compute_stats();

    EXPECT_EQ(transit.min_ns, 0U);
    EXPECT_EQ(transit.max_ns, 200U);
    EXPECT_DOUBLE_EQ(transit.mean_ns, 100.0);

    EXPECT_EQ(e2e.min_ns, 0U);
    EXPECT_EQ(e2e.max_ns, 500U);
    EXPECT_DOUBLE_EQ(e2e.mean_ns, 250.0);
}

TEST(PerformanceMonitorTest, BuildsAccurateReportAndFormattedSummary) {
    PerformanceMonitor monitor(100U);
    monitor.on_message_processed(100U, 250U, 400U);
    monitor.on_message_processed(200U, 400U, 600U);

    PipelineStats pstats{};
    pstats.messages_generated = 1000U;
    pstats.messages_pushed = 995U;
    pstats.messages_dropped = 5U;
    pstats.producer_retries = 42U;
    pstats.messages_popped = 995U;
    pstats.messages_decoded = 995U;
    pstats.peak_queue_depth = 256U;
    pstats.elapsed_ns = 500000000ULL;

    const PerformanceReport report = monitor.build_report(pstats, 1024U, "SPSC Test");
    EXPECT_EQ(report.label, "SPSC Test");
    EXPECT_NEAR(report.messages_per_sec, 1990.0, 1e-6);
    EXPECT_NEAR(report.peak_queue_utilization_pct, 25.0, 1e-6);
    EXPECT_EQ(report.messages_dropped, 5U);
    EXPECT_EQ(report.producer_retries, 42U);

    const std::string text = format_report(report);
    EXPECT_NE(text.find("SPSC Test"), std::string::npos);
    EXPECT_NE(text.find("Throughput"), std::string::npos);
    EXPECT_NE(text.find("p99.9="), std::string::npos);
}

TEST(PerformanceMonitorTest, IntegratesWithPipelineAndAnalytics) {
    SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = 314U;
    feed_cfg.instrument_count = 4U;
    feed_cfg.message_count = 15000U;
    feed_cfg.snapshot_interval = 500U;

    SyntheticFeedGenerator generator(feed_cfg);
    PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = 4096U;
    pipe_cfg.backpressure_policy = BackpressurePolicy::SpinWait;
    pipe_cfg.consumer_wait_strategy = ConsumerWaitStrategy::BusySpin;

    MarketDataPipeline<SpscRingBuffer> pipeline(pipe_cfg);
    MicrostructureEngine analytics(16U);
    PerformanceMonitor monitor(feed_cfg.message_count);

    const PipelineStats stats = pipeline.run(
        generator,
        [&](const MarketMessage& msg, TimestampNs dequeued_ns) noexcept {
            analytics.on_message(msg);
            const TimestampNs completed_ns = monotonic_now_ns();
            monitor.on_message_processed(msg.ingest_timestamp_ns, dequeued_ns, completed_ns);
        });

    const PerformanceReport report = monitor.build_report(stats, pipe_cfg.queue_capacity, "SPSC");
    EXPECT_EQ(report.messages_decoded, feed_cfg.message_count);
    EXPECT_EQ(report.queue_transit_latency.total_observations, feed_cfg.message_count);
    EXPECT_EQ(report.end_to_end_latency.total_observations, feed_cfg.message_count);
    EXPECT_GE(report.end_to_end_latency.p50_ns, report.queue_transit_latency.p50_ns);
    EXPECT_GE(report.end_to_end_latency.p99_ns, report.queue_transit_latency.p99_ns);
    EXPECT_GT(report.messages_per_sec, 0.0);
}

}