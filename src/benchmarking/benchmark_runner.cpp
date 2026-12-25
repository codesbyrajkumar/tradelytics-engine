#include "tradelytics/benchmarking/benchmark_runner.hpp"

#include <algorithm>
#include <fstream>
#include <iomanip>
#include <map>
#include <sstream>
#include <stdexcept>
#include <tuple>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/concurrency/mutex_ring_buffer.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/clock.hpp"

namespace tradelytics::benchmarking {

namespace {

template <template <typename> class QueueTemplate>
PerformanceReport execute_single_run(
    const BenchmarkScenario& scenario,
    const std::string& queue_label,
    std::uint64_t seed_offset) {
    market::SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = scenario.seed + seed_offset;
    feed_cfg.instrument_count = scenario.instrument_count;
    feed_cfg.message_count = scenario.message_count;
    feed_cfg.regime = scenario.regime;
    feed_cfg.snapshot_interval = 1000U;

    market::SyntheticFeedGenerator generator(feed_cfg);

    pipeline::PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = scenario.queue_capacity;
    pipe_cfg.backpressure_policy = scenario.backpressure_policy;
    pipe_cfg.consumer_wait_strategy = scenario.consumer_wait_strategy;
    pipe_cfg.producer_cpu_core = scenario.producer_cpu_core;
    pipe_cfg.consumer_cpu_core = scenario.consumer_cpu_core;
    pipe_cfg.track_queue_depth = scenario.measure_latency;
    pipe_cfg.enable_timestamps = scenario.measure_latency;

    pipeline::MarketDataPipeline<QueueTemplate> pipe(pipe_cfg);
    analytics::MicrostructureEngine analytics_engine(
        static_cast<std::size_t>(scenario.instrument_count) + 4U);

    const std::size_t sample_cap = scenario.measure_latency ? scenario.latency_sample_cap : 0U;
    PerformanceMonitor monitor(sample_cap, scenario.latency_sample_stride);

    pipeline::PipelineStats pstats{};
    if (scenario.measure_latency) {
        pstats = pipe.run(
            generator,
            [&](const market::MarketMessage& msg, core::TimestampNs dequeued_ns) noexcept {
                analytics_engine.on_message(msg);
                const core::TimestampNs completed_ns = core::monotonic_now_ns();
                monitor.on_message_processed(msg.ingest_timestamp_ns, dequeued_ns, completed_ns);
            });
    } else {
        pstats = pipe.run(
            generator,
            [&](const market::MarketMessage& msg, core::TimestampNs) noexcept {
                analytics_engine.on_message(msg);
            });
    }

    return monitor.build_report(pstats, scenario.queue_capacity, queue_label);
}

template <template <typename> class QueueTemplate>
void run_queue_variant(
    const BenchmarkScenario& scenario,
    const std::string& queue_name,
    std::vector<BenchmarkRunResult>& out_results) {
    for (std::uint32_t w = 0U; w < scenario.warmup_runs; ++w) {
        (void)execute_single_run<QueueTemplate>(scenario, queue_name, 1000U + w);
    }

    const std::string mode_str = scenario.measure_latency ? "Latency" : "Throughput";
    for (std::uint32_t r = 0U; r < scenario.measured_runs; ++r) {
        const PerformanceReport report =
            execute_single_run<QueueTemplate>(scenario, queue_name, r);
        out_results.push_back(BenchmarkRunResult{
            scenario.name,
            queue_name,
            mode_str,
            scenario.regime,
            r + 1U,
            report});
    }
}

}

std::vector<BenchmarkScenario> default_benchmark_scenarios(
    bool quick_mode,
    int producer_cpu_core,
    int consumer_cpu_core) {
    std::vector<BenchmarkScenario> scenarios;

    if (quick_mode) {
        BenchmarkScenario s1{};
        s1.name = "quick_throughput_50k_cap16k";
        s1.message_count = 50000U;
        s1.queue_capacity = 16384U;
        s1.regime = market::MarketRegime::Normal;
        s1.warmup_runs = 1U;
        s1.measured_runs = 2U;
        s1.measure_latency = false;
        s1.producer_cpu_core = producer_cpu_core;
        s1.consumer_cpu_core = consumer_cpu_core;
        scenarios.push_back(s1);

        BenchmarkScenario s2 = s1;
        s2.name = "quick_latency_50k_cap16k";
        s2.measure_latency = true;
        s2.latency_sample_cap = 50000U;
        scenarios.push_back(s2);

        return scenarios;
    }

    auto make_base = [&](const std::string& name,
                         std::uint64_t count,
                         std::size_t cap,
                         market::MarketRegime regime,
                         bool latency,
                         std::uint64_t stride) {
        BenchmarkScenario s{};
        s.name = name;
        s.message_count = count;
        s.queue_capacity = cap;
        s.regime = regime;
        s.warmup_runs = 1U;
        s.measured_runs = 3U;
        s.measure_latency = latency;
        s.latency_sample_cap = 250000U;
        s.latency_sample_stride = stride;
        s.producer_cpu_core = producer_cpu_core;
        s.consumer_cpu_core = consumer_cpu_core;
        return s;
    };

    scenarios.push_back(
        make_base("throughput_100k_cap16k_normal", 100000U, 16384U, market::MarketRegime::Normal, false, 1U));
    scenarios.push_back(
        make_base("latency_100k_cap16k_normal", 100000U, 16384U, market::MarketRegime::Normal, true, 1U));
    scenarios.push_back(
        make_base("throughput_1m_cap1k_normal", 1000000U, 1024U, market::MarketRegime::Normal, false, 1U));
    scenarios.push_back(
        make_base("throughput_1m_cap16k_normal", 1000000U, 16384U, market::MarketRegime::Normal, false, 1U));
    scenarios.push_back(
        make_base("throughput_1m_cap64k_normal", 1000000U, 65536U, market::MarketRegime::Normal, false, 1U));
    scenarios.push_back(
        make_base("latency_1m_cap16k_normal", 1000000U, 16384U, market::MarketRegime::Normal, true, 4U));
    scenarios.push_back(
        make_base("throughput_1m_cap16k_highvol", 1000000U, 16384U, market::MarketRegime::HighVolatility, false, 1U));
    scenarios.push_back(
        make_base("throughput_1m_cap16k_burst", 1000000U, 16384U, market::MarketRegime::Burst, false, 1U));
    scenarios.push_back(
        make_base("throughput_10m_cap64k_normal", 10000000U, 65536U, market::MarketRegime::Normal, false, 1U));

    return scenarios;
}

std::vector<BenchmarkRunResult> run_benchmark_scenario(const BenchmarkScenario& scenario) {
    std::vector<BenchmarkRunResult> results;
    results.reserve(static_cast<std::size_t>(scenario.measured_runs) * 2U);

    run_queue_variant<concurrency::SpscRingBuffer>(scenario, "SpscRingBuffer", results);
    run_queue_variant<concurrency::MutexRingBuffer>(scenario, "MutexRingBuffer", results);
    return results;
}

std::vector<BenchmarkRunResult> run_benchmark_suite(
    const std::vector<BenchmarkScenario>& scenarios) {
    std::vector<BenchmarkRunResult> all_results;
    for (const BenchmarkScenario& scenario : scenarios) {
        std::vector<BenchmarkRunResult> partial = run_benchmark_scenario(scenario);
        all_results.insert(
            all_results.end(),
            std::make_move_iterator(partial.begin()),
            std::make_move_iterator(partial.end()));
    }
    return all_results;
}

std::vector<QueueAggregateStats> aggregate_results(
    const std::vector<BenchmarkRunResult>& results) {
    using GroupKey = std::tuple<std::string, std::string>;
    std::map<GroupKey, std::vector<const BenchmarkRunResult*>> groups;
    std::vector<GroupKey> order;

    for (const BenchmarkRunResult& r : results) {
        const GroupKey key{r.scenario_name, r.queue_type};
        if (!groups.contains(key)) {
            order.push_back(key);
        }
        groups[key].push_back(&r);
    }

    std::vector<QueueAggregateStats> aggregated;
    aggregated.reserve(order.size());

    for (const GroupKey& key : order) {
        const auto& items = groups.at(key);
        const BenchmarkRunResult& first = *items.front();

        QueueAggregateStats agg{};
        agg.scenario_name = first.scenario_name;
        agg.queue_type = first.queue_type;
        agg.mode = first.mode;
        agg.regime = first.regime;
        agg.message_count = first.report.messages_generated;
        agg.queue_capacity = first.report.queue_capacity;
        agg.run_count = static_cast<std::uint32_t>(items.size());

        double sum_tp = 0.0;
        double sum_ms = 0.0;
        double sum_q50 = 0.0;
        double sum_q99 = 0.0;
        double sum_e50 = 0.0;
        double sum_e99 = 0.0;
        double sum_e999 = 0.0;

        for (const BenchmarkRunResult* item : items) {
            const PerformanceReport& rep = item->report;
            sum_tp += rep.messages_per_sec;
            agg.max_throughput_mps = std::max(agg.max_throughput_mps, rep.messages_per_sec);
            sum_ms += static_cast<double>(rep.elapsed_ns) / 1e6;
            sum_q50 += static_cast<double>(rep.queue_transit_latency.p50_ns);
            sum_q99 += static_cast<double>(rep.queue_transit_latency.p99_ns);
            sum_e50 += static_cast<double>(rep.end_to_end_latency.p50_ns);
            sum_e99 += static_cast<double>(rep.end_to_end_latency.p99_ns);
            sum_e999 += static_cast<double>(rep.end_to_end_latency.p999_ns);
            agg.total_dropped += rep.messages_dropped;
            agg.total_retries += rep.producer_retries;
        }

        const double denom = static_cast<double>(items.size());
        agg.mean_throughput_mps = sum_tp / denom;
        agg.mean_elapsed_ms = sum_ms / denom;
        agg.mean_queue_p50_ns = sum_q50 / denom;
        agg.mean_queue_p99_ns = sum_q99 / denom;
        agg.mean_e2e_p50_ns = sum_e50 / denom;
        agg.mean_e2e_p99_ns = sum_e99 / denom;
        agg.mean_e2e_p999_ns = sum_e999 / denom;

        aggregated.push_back(agg);
    }

    return aggregated;
}

std::string format_terminal_summary(const std::vector<BenchmarkRunResult>& results) {
    const std::vector<QueueAggregateStats> stats = aggregate_results(results);

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    oss << "=== tradelytics-engine Benchmark Summary ===\n";
    oss << std::left
        << std::setw(32) << "Scenario"
        << std::setw(17) << "Queue"
        << std::setw(12) << "Mode"
        << std::right
        << std::setw(14) << "Mean msg/s"
        << std::setw(12) << "Time(ms)"
        << std::setw(12) << "Q-p50(ns)"
        << std::setw(12) << "E2E-p99(ns)"
        << std::setw(10) << "Dropped"
        << '\n';
    oss << std::string(121U, '-') << '\n';

    for (const QueueAggregateStats& s : stats) {
        oss << std::left
            << std::setw(32) << s.scenario_name
            << std::setw(17) << s.queue_type
            << std::setw(12) << s.mode
            << std::right
            << std::setw(14) << s.mean_throughput_mps
            << std::setw(12) << s.mean_elapsed_ms
            << std::setw(12) << s.mean_queue_p50_ns
            << std::setw(12) << s.mean_e2e_p99_ns
            << std::setw(10) << s.total_dropped
            << '\n';
    }

    return oss.str();
}

void write_csv_report(
    const std::vector<BenchmarkRunResult>& results,
    const std::filesystem::path& output_path) {
    if (output_path.has_parent_path()) {
        std::filesystem::create_directories(output_path.parent_path());
    }

    std::ofstream out(output_path, std::ios::trunc);
    if (!out.is_open()) {
        throw std::runtime_error("Failed to open CSV report path for writing");
    }

    out << "scenario,queue_type,mode,regime,run_index,messages_generated,messages_decoded,"
        << "queue_capacity,peak_queue_depth,peak_utilization_pct,messages_dropped,"
        << "producer_retries,elapsed_ns,messages_per_sec,"
        << "queue_min_ns,queue_mean_ns,queue_p50_ns,queue_p90_ns,queue_p95_ns,queue_p99_ns,queue_p999_ns,queue_max_ns,"
        << "e2e_min_ns,e2e_mean_ns,e2e_p50_ns,e2e_p90_ns,e2e_p95_ns,e2e_p99_ns,e2e_p999_ns,e2e_max_ns\n";

    out << std::fixed << std::setprecision(2);
    for (const BenchmarkRunResult& r : results) {
        const PerformanceReport& rep = r.report;
        const LatencyStats& qt = rep.queue_transit_latency;
        const LatencyStats& e2e = rep.end_to_end_latency;

        out << r.scenario_name << ','
            << r.queue_type << ','
            << r.mode << ','
            << market::to_string(r.regime) << ','
            << r.run_index << ','
            << rep.messages_generated << ','
            << rep.messages_decoded << ','
            << rep.queue_capacity << ','
            << rep.peak_queue_depth << ','
            << rep.peak_queue_utilization_pct << ','
            << rep.messages_dropped << ','
            << rep.producer_retries << ','
            << rep.elapsed_ns << ','
            << rep.messages_per_sec << ','
            << qt.min_ns << ','
            << qt.mean_ns << ','
            << qt.p50_ns << ','
            << qt.p90_ns << ','
            << qt.p95_ns << ','
            << qt.p99_ns << ','
            << qt.p999_ns << ','
            << qt.max_ns << ','
            << e2e.min_ns << ','
            << e2e.mean_ns << ','
            << e2e.p50_ns << ','
            << e2e.p90_ns << ','
            << e2e.p95_ns << ','
            << e2e.p99_ns << ','
            << e2e.p999_ns << ','
            << e2e.max_ns << '\n';
    }
}

void write_markdown_report(
    const std::vector<BenchmarkRunResult>& results,
    const std::filesystem::path& output_path) {
    if (output_path.has_parent_path()) {
        std::filesystem::create_directories(output_path.parent_path());
    }

    std::ofstream out(output_path, std::ios::trunc);
    if (!out.is_open()) {
        throw std::runtime_error("Failed to open Markdown report path for writing");
    }

    const std::vector<QueueAggregateStats> agg = aggregate_results(results);

    std::map<std::string, double> spsc_tp;
    std::map<std::string, double> mutex_tp;
    for (const QueueAggregateStats& s : agg) {
        if (s.queue_type == "SpscRingBuffer") {
            spsc_tp[s.scenario_name] = s.mean_throughput_mps;
        } else if (s.queue_type == "MutexRingBuffer") {
            mutex_tp[s.scenario_name] = s.mean_throughput_mps;
        }
    }

    out << "# tradelytics-engine Benchmark Report\n\n";
    out << "| Scenario | Queue | Mode | Regime | Messages | Capacity | Mean msg/s | Mean Time (ms) | Queue p50 (ns) | E2E p99 (ns) | E2E p99.9 (ns) | Dropped |\n";
    out << "| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n";

    out << std::fixed << std::setprecision(2);
    for (const QueueAggregateStats& s : agg) {
        out << "| " << s.scenario_name
            << " | " << s.queue_type
            << " | " << s.mode
            << " | " << market::to_string(s.regime)
            << " | " << s.message_count
            << " | " << s.queue_capacity
            << " | " << s.mean_throughput_mps
            << " | " << s.mean_elapsed_ms
            << " | " << s.mean_queue_p50_ns
            << " | " << s.mean_e2e_p99_ns
            << " | " << s.mean_e2e_p999_ns
            << " | " << s.total_dropped
            << " |\n";
    }

    out << "\n## SPSC vs. Mutex Throughput Speedup\n\n";
    out << "| Scenario | SPSC Mean msg/s | Mutex Mean msg/s | Speedup (x) |\n";
    out << "| :--- | ---: | ---: | ---: |\n";

    for (const auto& [scenario, spsc_val] : spsc_tp) {
        const auto it = mutex_tp.find(scenario);
        if (it != mutex_tp.end() && it->second > 0.0) {
            const double speedup = spsc_val / it->second;
            out << "| " << scenario
                << " | " << spsc_val
                << " | " << it->second
                << " | " << speedup << "x |\n";
        }
    }
}

}