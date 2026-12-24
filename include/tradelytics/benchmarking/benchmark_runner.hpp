#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "tradelytics/benchmarking/performance_monitor.hpp"
#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"

namespace tradelytics::benchmarking {

struct BenchmarkScenario {
    std::string name{"normal_100k"};
    std::uint64_t message_count{100000U};
    std::size_t queue_capacity{16384U};
    market::MarketRegime regime{market::MarketRegime::Normal};
    std::uint32_t instrument_count{4U};
    std::uint64_t seed{42U};
    std::uint32_t warmup_runs{1U};
    std::uint32_t measured_runs{3U};
    bool measure_latency{false};
    std::size_t latency_sample_cap{200000U};
    std::uint64_t latency_sample_stride{1U};
    concurrency::BackpressurePolicy backpressure_policy{
        concurrency::BackpressurePolicy::SpinWait};
    pipeline::ConsumerWaitStrategy consumer_wait_strategy{
        pipeline::ConsumerWaitStrategy::BusySpin};
    int producer_cpu_core{-1};
    int consumer_cpu_core{-1};
};

struct BenchmarkRunResult {
    std::string scenario_name{};
    std::string queue_type{};
    std::string mode{};
    market::MarketRegime regime{market::MarketRegime::Normal};
    std::uint32_t run_index{0U};
    PerformanceReport report{};
};

struct QueueAggregateStats {
    std::string scenario_name{};
    std::string queue_type{};
    std::string mode{};
    market::MarketRegime regime{market::MarketRegime::Normal};
    std::uint64_t message_count{0U};
    std::size_t queue_capacity{0U};
    std::uint32_t run_count{0U};
    double mean_throughput_mps{0.0};
    double max_throughput_mps{0.0};
    double mean_elapsed_ms{0.0};
    double mean_queue_p50_ns{0.0};
    double mean_queue_p99_ns{0.0};
    double mean_e2e_p50_ns{0.0};
    double mean_e2e_p99_ns{0.0};
    double mean_e2e_p999_ns{0.0};
    std::uint64_t total_dropped{0U};
    std::uint64_t total_retries{0U};
};

[[nodiscard]] std::vector<BenchmarkScenario> default_benchmark_scenarios(
    bool quick_mode = false,
    int producer_cpu_core = -1,
    int consumer_cpu_core = -1);

[[nodiscard]] std::vector<BenchmarkRunResult> run_benchmark_scenario(
    const BenchmarkScenario& scenario);

[[nodiscard]] std::vector<BenchmarkRunResult> run_benchmark_suite(
    const std::vector<BenchmarkScenario>& scenarios);

[[nodiscard]] std::vector<QueueAggregateStats> aggregate_results(
    const std::vector<BenchmarkRunResult>& results);

[[nodiscard]] std::string format_terminal_summary(
    const std::vector<BenchmarkRunResult>& results);

void write_csv_report(
    const std::vector<BenchmarkRunResult>& results,
    const std::filesystem::path& output_path);

void write_markdown_report(
    const std::vector<BenchmarkRunResult>& results,
    const std::filesystem::path& output_path);

}