#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/market_data_pipeline.hpp"
#include "tradelytics/replay/market_data_replay.hpp"

namespace tradelytics::core {

enum class CliMode : std::uint8_t {
    Run = 0,
    Record = 1,
    Replay = 2,
    Benchmark = 3,
    Help = 4,
    Version = 5
};

enum class QueueSelection : std::uint8_t {
    Spsc = 0,
    Mutex = 1
};

struct CliOptions {
    CliMode mode{CliMode::Run};
    QueueSelection queue{QueueSelection::Spsc};
    std::uint64_t message_count{100000U};
    std::size_t queue_capacity{16384U};
    std::uint32_t instrument_count{4U};
    std::uint64_t seed{42U};
    std::uint64_t target_rate_per_sec{0U};
    market::MarketRegime regime{market::MarketRegime::Normal};
    concurrency::BackpressurePolicy backpressure{concurrency::BackpressurePolicy::SpinWait};
    pipeline::ConsumerWaitStrategy wait_strategy{pipeline::ConsumerWaitStrategy::BusySpin};
    int producer_cpu_core{-1};
    int consumer_cpu_core{-1};
    bool measure_latency{true};
    bool show_analytics{true};
    bool benchmark_full{false};
    replay::ReplayMode replay_mode{replay::ReplayMode::MaxThroughput};
    double replay_speed{1.0};
    std::filesystem::path input_file{};
    std::filesystem::path output_file{"reports/recording.bin"};
    std::filesystem::path csv_path{"reports/benchmark_results.csv"};
    std::filesystem::path md_path{"reports/benchmark_report.md"};
};

struct CliParseResult {
    bool ok{true};
    CliOptions options{};
    std::string error_message{};
};

[[nodiscard]] std::string cli_usage();
[[nodiscard]] CliParseResult parse_cli_args(const std::vector<std::string>& args);
[[nodiscard]] int run_cli(
    const CliOptions& options,
    std::ostream& out = std::cout,
    std::ostream& err = std::cerr);

}