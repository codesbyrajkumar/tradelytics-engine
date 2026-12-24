#include "tradelytics/benchmarking/performance_monitor.hpp"

#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <utility>

namespace tradelytics::benchmarking {

namespace {

std::uint64_t nearest_rank_percentile_bps(
    const std::vector<std::uint64_t>& sorted_samples,
    std::uint64_t percentile_bps) noexcept {
    if (sorted_samples.empty()) {
        return 0U;
    }
    const std::uint64_t n = static_cast<std::uint64_t>(sorted_samples.size());
    const std::uint64_t rank = (n * percentile_bps + 9999U) / 10000U;
    const std::size_t idx =
        rank <= 1U ? 0U : std::min(sorted_samples.size() - 1U, static_cast<std::size_t>(rank - 1U));
    return sorted_samples[idx];
}

}

LatencyRecorder::LatencyRecorder(std::size_t max_samples, std::uint64_t sample_stride)
    : max_samples_(max_samples),
      sample_stride_(sample_stride == 0U ? 1U : sample_stride),
      min_ns_(std::numeric_limits<std::uint64_t>::max()) {
    samples_.reserve(max_samples_);
}

void LatencyRecorder::record(std::uint64_t latency_ns) noexcept {
    const std::uint64_t obs_index = total_observations_;
    ++total_observations_;

    if (latency_ns < min_ns_) {
        min_ns_ = latency_ns;
    }
    if (latency_ns > max_ns_) {
        max_ns_ = latency_ns;
    }
    sum_ns_ += static_cast<long double>(latency_ns);

    if ((obs_index % sample_stride_) == 0U && samples_.size() < max_samples_) {
        samples_.push_back(latency_ns);
    }
}

void LatencyRecorder::reset() noexcept {
    samples_.clear();
    total_observations_ = 0U;
    min_ns_ = std::numeric_limits<std::uint64_t>::max();
    max_ns_ = 0U;
    sum_ns_ = 0.0L;
}

std::uint64_t LatencyRecorder::total_observations() const noexcept {
    return total_observations_;
}

std::size_t LatencyRecorder::sample_count() const noexcept {
    return samples_.size();
}

std::size_t LatencyRecorder::max_samples() const noexcept {
    return max_samples_;
}

LatencyStats LatencyRecorder::compute_stats() const {
    LatencyStats stats{};
    stats.total_observations = total_observations_;
    stats.sample_count = samples_.size();

    if (total_observations_ == 0U) {
        return stats;
    }

    stats.min_ns = min_ns_;
    stats.max_ns = max_ns_;
    stats.mean_ns = static_cast<double>(sum_ns_ / static_cast<long double>(total_observations_));

    if (samples_.empty()) {
        return stats;
    }

    std::vector<std::uint64_t> sorted = samples_;
    std::sort(sorted.begin(), sorted.end());

    stats.p50_ns = nearest_rank_percentile_bps(sorted, 5000U);
    stats.p90_ns = nearest_rank_percentile_bps(sorted, 9000U);
    stats.p95_ns = nearest_rank_percentile_bps(sorted, 9500U);
    stats.p99_ns = nearest_rank_percentile_bps(sorted, 9900U);
    stats.p999_ns = nearest_rank_percentile_bps(sorted, 9990U);
    return stats;
}

PerformanceMonitor::PerformanceMonitor(std::size_t max_samples, std::uint64_t sample_stride)
    : queue_transit_(max_samples, sample_stride),
      end_to_end_(max_samples, sample_stride) {}

void PerformanceMonitor::on_message_processed(
    core::TimestampNs ingest_ns,
    core::TimestampNs dequeued_ns,
    core::TimestampNs completed_ns) noexcept {
    const std::uint64_t transit_ns =
        (dequeued_ns >= ingest_ns) ? (dequeued_ns - ingest_ns) : 0U;
    const std::uint64_t e2e_ns =
        (completed_ns >= ingest_ns) ? (completed_ns - ingest_ns) : transit_ns;
    queue_transit_.record(transit_ns);
    end_to_end_.record(e2e_ns);
}

void PerformanceMonitor::reset() noexcept {
    queue_transit_.reset();
    end_to_end_.reset();
}

const LatencyRecorder& PerformanceMonitor::queue_transit_recorder() const noexcept {
    return queue_transit_;
}

const LatencyRecorder& PerformanceMonitor::end_to_end_recorder() const noexcept {
    return end_to_end_;
}

PerformanceReport PerformanceMonitor::build_report(
    const pipeline::PipelineStats& pipeline_stats,
    std::size_t queue_capacity,
    std::string label) const {
    PerformanceReport report{};
    report.label = std::move(label);
    report.messages_generated = pipeline_stats.messages_generated;
    report.messages_pushed = pipeline_stats.messages_pushed;
    report.messages_popped = pipeline_stats.messages_popped;
    report.messages_decoded = pipeline_stats.messages_decoded;
    report.messages_dropped = pipeline_stats.messages_dropped;
    report.producer_retries = pipeline_stats.producer_retries;
    report.decode_errors = pipeline_stats.decode_errors;
    report.sequence_gaps = pipeline_stats.sequence_gaps;
    report.missing_messages = pipeline_stats.missing_messages;
    report.queue_capacity = queue_capacity;
    report.peak_queue_depth = pipeline_stats.peak_queue_depth;
    if (queue_capacity > 0U) {
        report.peak_queue_utilization_pct =
            (static_cast<double>(pipeline_stats.peak_queue_depth) * 100.0) /
            static_cast<double>(queue_capacity);
    }
    report.elapsed_ns = pipeline_stats.elapsed_ns;
    if (pipeline_stats.elapsed_ns > 0U && pipeline_stats.messages_decoded > 0U) {
        report.messages_per_sec =
            (static_cast<double>(pipeline_stats.messages_decoded) * 1e9) /
            static_cast<double>(pipeline_stats.elapsed_ns);
    }
    report.queue_transit_latency = queue_transit_.compute_stats();
    report.end_to_end_latency = end_to_end_.compute_stats();
    return report;
}

std::string format_report(const PerformanceReport& report) {
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    oss << "=== " << report.label << " ===\n";
    oss << "Messages Decoded   : " << report.messages_decoded
        << " / " << report.messages_generated << '\n';
    oss << "Throughput         : " << report.messages_per_sec << " msg/s\n";
    oss << "Elapsed Time       : " << (static_cast<double>(report.elapsed_ns) / 1e6) << " ms\n";
    oss << "Queue Utilization  : " << report.peak_queue_depth << " / " << report.queue_capacity
        << " (" << report.peak_queue_utilization_pct << "%)\n";
    oss << "Dropped / Retries  : " << report.messages_dropped
        << " dropped, " << report.producer_retries << " retries\n";
    oss << "Integrity          : " << report.decode_errors << " decode errors, "
        << report.sequence_gaps << " gaps, " << report.missing_messages << " missing\n";

    auto append_latency = [&oss](const char* title, const LatencyStats& s) {
        oss << title << " (ns) [samples=" << s.sample_count << "]: "
            << "min=" << s.min_ns
            << ", mean=" << s.mean_ns
            << ", p50=" << s.p50_ns
            << ", p90=" << s.p90_ns
            << ", p95=" << s.p95_ns
            << ", p99=" << s.p99_ns
            << ", p99.9=" << s.p999_ns
            << ", max=" << s.max_ns << '\n';
    };

    append_latency("Queue Transit      ", report.queue_transit_latency);
    append_latency("End-to-End         ", report.end_to_end_latency);
    return oss.str();
}

}