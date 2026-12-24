#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "tradelytics/benchmarking/benchmark_runner.hpp"

namespace {

using namespace tradelytics::benchmarking;
using tradelytics::market::MarketRegime;

class TempReportFile {
public:
    explicit TempReportFile(const std::string& name)
        : path_(std::filesystem::temp_directory_path() / name) {
        std::filesystem::remove(path_);
    }

    ~TempReportFile() noexcept {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept {
        return path_;
    }

private:
    std::filesystem::path path_;
};

TEST(BenchmarkRunnerTest, ExecutesWarmupAndMeasuredRunsForBothQueues) {
    BenchmarkScenario scenario{};
    scenario.name = "unit_throughput_5k";
    scenario.message_count = 5000U;
    scenario.queue_capacity = 1024U;
    scenario.regime = MarketRegime::Normal;
    scenario.warmup_runs = 1U;
    scenario.measured_runs = 2U;
    scenario.measure_latency = false;

    const std::vector<BenchmarkRunResult> results = run_benchmark_scenario(scenario);
    ASSERT_EQ(results.size(), 4U);

    for (const BenchmarkRunResult& r : results) {
        EXPECT_EQ(r.scenario_name, "unit_throughput_5k");
        EXPECT_EQ(r.mode, "Throughput");
        EXPECT_EQ(r.report.messages_decoded, 5000U);
        EXPECT_EQ(r.report.messages_dropped, 0U);
        EXPECT_GT(r.report.messages_per_sec, 0.0);
        EXPECT_EQ(r.report.queue_transit_latency.total_observations, 0U);
    }
}

TEST(BenchmarkRunnerTest, LatencyModePopulatesTransitAndEndToEndPercentiles) {
    BenchmarkScenario scenario{};
    scenario.name = "unit_latency_5k";
    scenario.message_count = 5000U;
    scenario.queue_capacity = 2048U;
    scenario.regime = MarketRegime::Burst;
    scenario.warmup_runs = 0U;
    scenario.measured_runs = 1U;
    scenario.measure_latency = true;
    scenario.latency_sample_cap = 5000U;

    const std::vector<BenchmarkRunResult> results = run_benchmark_scenario(scenario);
    ASSERT_EQ(results.size(), 2U);

    for (const BenchmarkRunResult& r : results) {
        EXPECT_EQ(r.mode, "Latency");
        EXPECT_EQ(r.report.queue_transit_latency.total_observations, 5000U);
        EXPECT_EQ(r.report.end_to_end_latency.total_observations, 5000U);
        EXPECT_GE(r.report.end_to_end_latency.p50_ns, r.report.queue_transit_latency.p50_ns);
    }
}

TEST(BenchmarkRunnerTest, AggregatesAndExportsCsvAndMarkdownReports) {
    BenchmarkScenario scenario{};
    scenario.name = "unit_export_3k";
    scenario.message_count = 3000U;
    scenario.queue_capacity = 1024U;
    scenario.warmup_runs = 0U;
    scenario.measured_runs = 2U;
    scenario.measure_latency = true;
    scenario.latency_sample_cap = 3000U;

    const std::vector<BenchmarkRunResult> results = run_benchmark_scenario(scenario);
    const std::vector<QueueAggregateStats> agg = aggregate_results(results);
    ASSERT_EQ(agg.size(), 2U);

    const std::string terminal = format_terminal_summary(results);
    EXPECT_NE(terminal.find("SpscRingBuffer"), std::string::npos);
    EXPECT_NE(terminal.find("MutexRingBuffer"), std::string::npos);

    TempReportFile csv_file("tradelytics_bench_test.csv");
    TempReportFile md_file("tradelytics_bench_test.md");

    write_csv_report(results, csv_file.path());
    write_markdown_report(results, md_file.path());

    ASSERT_TRUE(std::filesystem::exists(csv_file.path()));
    ASSERT_TRUE(std::filesystem::exists(md_file.path()));

    std::ifstream csv_in(csv_file.path());
    std::string line;
    std::size_t csv_lines = 0U;
    while (std::getline(csv_in, line)) {
        ++csv_lines;
    }
    EXPECT_EQ(csv_lines, 5U);

    std::ifstream md_in(md_file.path());
    std::stringstream md_buf;
    md_buf << md_in.rdbuf();
    const std::string md_content = md_buf.str();
    EXPECT_NE(md_content.find("SPSC vs. Mutex Throughput Speedup"), std::string::npos);
    EXPECT_NE(md_content.find("unit_export_3k"), std::string::npos);
}

TEST(BenchmarkRunnerTest, DefaultFullMatrixCoversRequiredScalesAndRegimes) {
    const std::vector<BenchmarkScenario> full = default_benchmark_scenarios(false);
    ASSERT_GE(full.size(), 9U);

    bool has_100k = false;
    bool has_1m = false;
    bool has_10m = false;
    bool has_high_vol = false;
    bool has_burst = false;
    for (const BenchmarkScenario& s : full) {
        if (s.message_count == 100000U) {
            has_100k = true;
        }
        if (s.message_count == 1000000U) {
            has_1m = true;
        }
        if (s.message_count == 10000000U) {
            has_10m = true;
        }
        if (s.regime == MarketRegime::HighVolatility) {
            has_high_vol = true;
        }
        if (s.regime == MarketRegime::Burst) {
            has_burst = true;
        }
    }

    EXPECT_TRUE(has_100k);
    EXPECT_TRUE(has_1m);
    EXPECT_TRUE(has_10m);
    EXPECT_TRUE(has_high_vol);
    EXPECT_TRUE(has_burst);
}

}