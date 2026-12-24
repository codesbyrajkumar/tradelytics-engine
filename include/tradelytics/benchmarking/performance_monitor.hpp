#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "tradelytics/core/clock.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"

namespace tradelytics::benchmarking {

struct LatencyStats {
    std::uint64_t total_observations{0U};
    std::size_t sample_count{0U};
    std::uint64_t min_ns{0U};
    std::uint64_t max_ns{0U};
    double mean_ns{0.0};
    std::uint64_t p50_ns{0U};
    std::uint64_t p90_ns{0U};
    std::uint64_t p95_ns{0U};
    std::uint64_t p99_ns{0U};
    std::uint64_t p999_ns{0U};
};

class LatencyRecorder {
public:
    explicit LatencyRecorder(std::size_t max_samples = 1000000U, std::uint64_t sample_stride = 1U);

    void record(std::uint64_t latency_ns) noexcept;
    void reset() noexcept;

    [[nodiscard]] std::uint64_t total_observations() const noexcept;
    [[nodiscard]] std::size_t sample_count() const noexcept;
    [[nodiscard]] std::size_t max_samples() const noexcept;
    [[nodiscard]] LatencyStats compute_stats() const;

private:
    std::vector<std::uint64_t> samples_;
    std::size_t max_samples_{0U};
    std::uint64_t sample_stride_{1U};
    std::uint64_t total_observations_{0U};
    std::uint64_t min_ns_{0U};
    std::uint64_t max_ns_{0U};
    long double sum_ns_{0.0L};
};

struct PerformanceReport {
    std::string label{};
    std::uint64_t messages_generated{0U};
    std::uint64_t messages_pushed{0U};
    std::uint64_t messages_popped{0U};
    std::uint64_t messages_decoded{0U};
    std::uint64_t messages_dropped{0U};
    std::uint64_t producer_retries{0U};
    std::uint64_t decode_errors{0U};
    std::uint64_t sequence_gaps{0U};
    std::uint64_t missing_messages{0U};
    std::size_t queue_capacity{0U};
    std::size_t peak_queue_depth{0U};
    double peak_queue_utilization_pct{0.0};
    core::TimestampNs elapsed_ns{0U};
    double messages_per_sec{0.0};
    LatencyStats queue_transit_latency{};
    LatencyStats end_to_end_latency{};
};

class PerformanceMonitor {
public:
    explicit PerformanceMonitor(
        std::size_t max_samples = 1000000U,
        std::uint64_t sample_stride = 1U);

    void on_message_processed(
        core::TimestampNs ingest_ns,
        core::TimestampNs dequeued_ns,
        core::TimestampNs completed_ns) noexcept;

    void reset() noexcept;

    [[nodiscard]] const LatencyRecorder& queue_transit_recorder() const noexcept;
    [[nodiscard]] const LatencyRecorder& end_to_end_recorder() const noexcept;

    [[nodiscard]] PerformanceReport build_report(
        const pipeline::PipelineStats& pipeline_stats,
        std::size_t queue_capacity,
        std::string label = "Pipeline") const;

private:
    LatencyRecorder queue_transit_;
    LatencyRecorder end_to_end_;
};

[[nodiscard]] std::string format_report(const PerformanceReport& report);

}