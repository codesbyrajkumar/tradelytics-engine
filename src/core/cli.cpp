#include "tradelytics/core/cli.hpp"

#include <atomic>
#include <bit>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <string_view>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/benchmarking/benchmark_runner.hpp"
#include "tradelytics/benchmarking/performance_monitor.hpp"
#include "tradelytics/concurrency/mutex_ring_buffer.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/core/thread_utils.hpp"
#include "tradelytics/core/version.hpp"

namespace tradelytics::core {

namespace {

bool parse_u64(const std::string& text, std::uint64_t& out) {
    if (text.empty() || text[0] == '-') {
        return false;
    }
    try {
        std::size_t pos = 0U;
        const unsigned long long val = std::stoull(text, &pos, 10);
        if (pos != text.size()) {
            return false;
        }
        out = static_cast<std::uint64_t>(val);
        return true;
    } catch (...) {
        return false;
    }
}

bool parse_int(const std::string& text, int& out) {
    if (text.empty()) {
        return false;
    }
    try {
        std::size_t pos = 0U;
        const int val = std::stoi(text, &pos, 10);
        if (pos != text.size()) {
            return false;
        }
        out = val;
        return true;
    } catch (...) {
        return false;
    }
}

bool parse_double(const std::string& text, double& out) {
    if (text.empty()) {
        return false;
    }
    try {
        std::size_t pos = 0U;
        const double val = std::stod(text, &pos);
        if (pos != text.size()) {
            return false;
        }
        out = val;
        return true;
    } catch (...) {
        return false;
    }
}

void print_analytics_table(
    const analytics::MicrostructureEngine& engine,
    TimestampNs elapsed_ns,
    std::ostream& out) {
    const analytics::GlobalAnalyticsSummary sum = engine.summary(elapsed_ns);
    out << std::fixed << std::setprecision(4);
    out << "\n=== Market Microstructure Analytics ===\n";
    out << "Total Messages : " << sum.total_messages
        << " (Quotes=" << sum.total_quotes
        << ", Trades=" << sum.total_trades
        << ", Snapshots=" << sum.total_snapshots << ")\n";
    out << "Total Volume   : " << sum.total_traded_volume
        << " | Active Instruments: " << sum.active_instruments
        << " | Rate: " << std::setprecision(2) << sum.message_rate_per_sec << " msg/s\n\n";

    out << std::left
        << std::setw(6) << "ID"
        << std::right
        << std::setw(12) << "Bid"
        << std::setw(12) << "Ask"
        << std::setw(10) << "Spread"
        << std::setw(12) << "Mid"
        << std::setw(12) << "Micro"
        << std::setw(12) << "VWAP"
        << std::setw(10) << "OBI"
        << std::setw(10) << "Trades"
        << std::setw(12) << "Volume"
        << '\n';
    out << std::string(108U, '-') << '\n';

    const auto active = engine.active_instruments();
    for (const analytics::InstrumentAnalytics& m : active) {
        out << std::left << std::setw(6) << m.instrument_id
            << std::right << std::fixed << std::setprecision(4)
            << std::setw(12) << market::to_double_price(m.best_bid)
            << std::setw(12) << market::to_double_price(m.best_ask)
            << std::setw(10) << m.spread()
            << std::setw(12) << m.midprice()
            << std::setw(12) << m.microprice()
            << std::setw(12) << m.vwap()
            << std::setw(10) << m.order_book_imbalance()
            << std::setw(10) << m.trade_count
            << std::setw(12) << m.total_traded_volume
            << '\n';
    }
}

template <template <typename> class QueueTemplate>
int execute_pipeline_mode(
    const CliOptions& options,
    const std::string& queue_label,
    std::ostream& out) {
    market::SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = options.seed;
    feed_cfg.instrument_count = options.instrument_count;
    feed_cfg.message_count = options.message_count;
    feed_cfg.target_rate_per_sec = options.target_rate_per_sec;
    feed_cfg.regime = options.regime;
    feed_cfg.snapshot_interval = 1000U;

    market::SyntheticFeedGenerator generator(feed_cfg);

    pipeline::PipelineConfig pipe_cfg{};
    pipe_cfg.queue_capacity = options.queue_capacity;
    pipe_cfg.backpressure_policy = options.backpressure;
    pipe_cfg.consumer_wait_strategy = options.wait_strategy;
    pipe_cfg.producer_cpu_core = options.producer_cpu_core;
    pipe_cfg.consumer_cpu_core = options.consumer_cpu_core;
    pipe_cfg.track_queue_depth = true;
    pipe_cfg.enable_timestamps = options.measure_latency;

    pipeline::MarketDataPipeline<QueueTemplate> pipe(pipe_cfg);
    analytics::MicrostructureEngine analytics_engine(
        static_cast<std::size_t>(options.instrument_count) + 4U);

    const std::size_t sample_cap = options.measure_latency
                                       ? std::min<std::size_t>(
                                             static_cast<std::size_t>(options.message_count),
                                             500000U)
                                       : 0U;
    benchmarking::PerformanceMonitor monitor(sample_cap, 1U);

    pipeline::PipelineStats pstats{};
    if (options.measure_latency) {
        pstats = pipe.run(
            generator,
            [&](const market::MarketMessage& msg, TimestampNs dequeued_ns) noexcept {
                analytics_engine.on_message(msg);
                const TimestampNs completed_ns = monotonic_now_ns();
                monitor.on_message_processed(msg.ingest_timestamp_ns, dequeued_ns, completed_ns);
            });
    } else {
        pstats = pipe.run(
            generator,
            [&](const market::MarketMessage& msg, TimestampNs) noexcept {
                analytics_engine.on_message(msg);
            });
    }

    const benchmarking::PerformanceReport report =
        monitor.build_report(pstats, options.queue_capacity, queue_label);
    out << benchmarking::format_report(report);

    if (options.show_analytics) {
        print_analytics_table(analytics_engine, pstats.elapsed_ns, out);
    }

    return 0;
}

int execute_record_mode(const CliOptions& options, std::ostream& out) {
    if (options.output_file.has_parent_path()) {
        std::filesystem::create_directories(options.output_file.parent_path());
    }

    market::SyntheticFeedConfig feed_cfg{};
    feed_cfg.seed = options.seed;
    feed_cfg.instrument_count = options.instrument_count;
    feed_cfg.message_count = options.message_count;
    feed_cfg.regime = options.regime;
    feed_cfg.snapshot_interval = 1000U;

    market::SyntheticFeedGenerator generator(feed_cfg);
    replay::MarketDataRecorder recorder(options.output_file);

    const TimestampNs start_ns = monotonic_now_ns();
    while (generator.has_next()) {
        const market::MarketMessage msg = generator.next();
        if (!recorder.write_message(msg)) {
            throw std::runtime_error("Failed to write synthetic message to recording file");
        }
    }
    recorder.close();
    const TimestampNs end_ns = monotonic_now_ns();
    const double elapsed_ms =
        static_cast<double>((end_ns >= start_ns) ? (end_ns - start_ns) : 0U) / 1e6;

    out << "=== Recording Complete ===\n";
    out << "File            : " << options.output_file.string() << '\n';
    out << "Records Written : " << recorder.records_written() << '\n';
    out << "Bytes Written   : " << recorder.bytes_written() << '\n';
    out << std::fixed << std::setprecision(2)
        << "Elapsed Time    : " << elapsed_ms << " ms\n";
    return 0;
}

int execute_replay_mode(const CliOptions& options, std::ostream& out) {
    replay::MarketDataReplayer replayer(options.input_file);
    analytics::MicrostructureEngine analytics_engine(
        static_cast<std::size_t>(options.instrument_count) + 64U);

    replay::ReplayConfig cfg{};
    cfg.mode = options.replay_mode;
    cfg.speed_multiplier = options.replay_speed;
    cfg.validate_sequence = true;
    cfg.initial_expected_sequence = 1U;
    cfg.stop_on_corrupt_record = true;

    const replay::ReplayStats stats = replayer.replay(
        cfg,
        [&analytics_engine](const market::MarketMessage& msg) noexcept {
            analytics_engine.on_message(msg);
        });

    out << std::fixed << std::setprecision(2);
    out << "=== Replay Complete ===\n";
    out << "File             : " << options.input_file.string() << '\n';
    out << "Records Read     : " << stats.records_read << '\n';
    out << "Messages Decoded : " << stats.messages_decoded << '\n';
    out << "Throughput       : " << stats.messages_per_sec() << " msg/s\n";
    out << "Elapsed Time     : " << (static_cast<double>(stats.elapsed_ns) / 1e6) << " ms\n";
    out << "Integrity        : " << stats.decode_errors << " decode errors, "
        << stats.sequence_gaps << " gaps, " << stats.missing_messages << " missing, "
        << stats.duplicate_messages << " duplicates, "
        << stats.out_of_order_messages << " out-of-order\n";

    if (options.show_analytics) {
        print_analytics_table(analytics_engine, stats.elapsed_ns, out);
    }

    return (stats.decode_errors == 0U && !stats.truncated_record) ? 0 : 1;
}

int execute_benchmark_mode(const CliOptions& options, std::ostream& out) {
    const auto scenarios = benchmarking::default_benchmark_scenarios(
        !options.benchmark_full,
        options.producer_cpu_core,
        options.consumer_cpu_core);

    out << "Running " << scenarios.size() << " scenarios ("
        << (options.benchmark_full ? "full" : "quick") << " mode)...\n";

    const auto results = benchmarking::run_benchmark_suite(scenarios);
    out << '\n' << benchmarking::format_terminal_summary(results);

    benchmarking::write_csv_report(results, options.csv_path);
    benchmarking::write_markdown_report(results, options.md_path);

    out << "\nSaved CSV report to: " << options.csv_path.string() << '\n';
    out << "Saved Markdown report to: " << options.md_path.string() << '\n';
    return 0;
}

}

std::string cli_usage() {
    std::ostringstream oss;
    oss << engine_name() << " v" << engine_version() << " - Lock-Free Market Data Engine\n\n"
        << "Usage:\n"
        << "  tradelytics-engine [--mode <run|record|replay|benchmark>] [options]\n\n"
        << "Options:\n"
        << "  --mode <name>          Execution mode: run (default), record, replay, benchmark\n"
        << "  --queue <type>         Queue type for run mode: spsc (default), mutex\n"
        << "  --messages <n>         Number of synthetic messages (default: 100000)\n"
        << "  --capacity <n>         Ring buffer power-of-two capacity (default: 16384)\n"
        << "  --instruments <n>      Number of synthetic instruments (default: 4)\n"
        << "  --seed <n>             Deterministic RNG seed (default: 42)\n"
        << "  --rate <n>             Target message rate per second, 0=unthrottled (default: 0)\n"
        << "  --regime <name>        Traffic regime: normal, highvol, burst (default: normal)\n"
        << "  --backpressure <mode>  Backpressure policy: spin, yield, drop (default: spin)\n"
        << "  --wait <mode>          Consumer wait strategy: spin, yield (default: spin)\n"
        << "  --producer-core <id>   Pin producer thread to Linux CPU core (default: -1)\n"
        << "  --consumer-core <id>   Pin consumer thread to Linux CPU core (default: -1)\n"
        << "  --no-latency           Disable per-message latency sampling in run mode\n"
        << "  --no-analytics         Hide per-instrument analytics table\n"
        << "  --output <path>        Output file for record mode (default: reports/recording.bin)\n"
        << "  --input <path>         Input recording file for replay mode\n"
        << "  --replay-mode <mode>   Replay mode: max, timed (default: max)\n"
        << "  --speed <factor>       Timed replay speed multiplier (default: 1.0)\n"
        << "  --quick | --full       Benchmark suite scope (default: --quick)\n"
        << "  --csv <path>           CSV output path for benchmark mode\n"
        << "  --md <path>            Markdown output path for benchmark mode\n"
        << "  -h, --help             Show this help message\n"
        << "  -v, --version          Show engine version and hardware lock-free status\n";
    return oss.str();
}

CliParseResult parse_cli_args(const std::vector<std::string>& args) {
    CliParseResult result{};

    auto require_value = [&](std::size_t& idx, const std::string& flag) -> const std::string* {
        if (idx + 1U >= args.size()) {
            result.ok = false;
            result.error_message = "Missing value for option: " + flag;
            return nullptr;
        }
        ++idx;
        return &args[idx];
    };

    for (std::size_t i = 0U; i < args.size(); ++i) {
        const std::string& arg = args[i];

        if (arg == "-h" || arg == "--help") {
            result.options.mode = CliMode::Help;
            return result;
        }
        if (arg == "-v" || arg == "--version") {
            result.options.mode = CliMode::Version;
            return result;
        }
        if (arg == "--no-latency") {
            result.options.measure_latency = false;
            continue;
        }
        if (arg == "--no-analytics") {
            result.options.show_analytics = false;
            continue;
        }
        if (arg == "--quick") {
            result.options.benchmark_full = false;
            continue;
        }
        if (arg == "--full") {
            result.options.benchmark_full = true;
            continue;
        }

        if (arg == "--mode") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "run") {
                result.options.mode = CliMode::Run;
            } else if (*val == "record") {
                result.options.mode = CliMode::Record;
            } else if (*val == "replay") {
                result.options.mode = CliMode::Replay;
            } else if (*val == "benchmark") {
                result.options.mode = CliMode::Benchmark;
            } else {
                result.ok = false;
                result.error_message = "Invalid --mode value: " + *val;
                return result;
            }
        } else if (arg == "--queue") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "spsc") {
                result.options.queue = QueueSelection::Spsc;
            } else if (*val == "mutex") {
                result.options.queue = QueueSelection::Mutex;
            } else {
                result.ok = false;
                result.error_message = "Invalid --queue value: " + *val;
                return result;
            }
        } else if (arg == "--messages") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_u64(*val, result.options.message_count) ||
                result.options.message_count == 0U) {
                result.ok = false;
                result.error_message = "Invalid --messages value (must be positive integer)";
                return result;
            }
        } else if (arg == "--capacity") {
            const std::string* val = require_value(i, arg);
            std::uint64_t parsed = 0U;
            if (!val || !parse_u64(*val, parsed) || parsed < 2U ||
                !std::has_single_bit(parsed)) {
                result.ok = false;
                result.error_message = "Invalid --capacity value (must be power of two >= 2)";
                return result;
            }
            result.options.queue_capacity = static_cast<std::size_t>(parsed);
        } else if (arg == "--instruments") {
            const std::string* val = require_value(i, arg);
            std::uint64_t parsed = 0U;
            if (!val || !parse_u64(*val, parsed) || parsed == 0U || parsed > 10000U) {
                result.ok = false;
                result.error_message = "Invalid --instruments value (must be 1..10000)";
                return result;
            }
            result.options.instrument_count = static_cast<std::uint32_t>(parsed);
        } else if (arg == "--seed") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_u64(*val, result.options.seed)) {
                result.ok = false;
                result.error_message = "Invalid --seed value";
                return result;
            }
        } else if (arg == "--rate") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_u64(*val, result.options.target_rate_per_sec)) {
                result.ok = false;
                result.error_message = "Invalid --rate value";
                return result;
            }
        } else if (arg == "--regime") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "normal") {
                result.options.regime = market::MarketRegime::Normal;
            } else if (*val == "highvol") {
                result.options.regime = market::MarketRegime::HighVolatility;
            } else if (*val == "burst") {
                result.options.regime = market::MarketRegime::Burst;
            } else {
                result.ok = false;
                result.error_message = "Invalid --regime value: " + *val;
                return result;
            }
        } else if (arg == "--backpressure") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "spin") {
                result.options.backpressure = concurrency::BackpressurePolicy::SpinWait;
            } else if (*val == "yield") {
                result.options.backpressure = concurrency::BackpressurePolicy::YieldWait;
            } else if (*val == "drop") {
                result.options.backpressure = concurrency::BackpressurePolicy::DropNewest;
            } else {
                result.ok = false;
                result.error_message = "Invalid --backpressure value: " + *val;
                return result;
            }
        } else if (arg == "--wait") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "spin") {
                result.options.wait_strategy = pipeline::ConsumerWaitStrategy::BusySpin;
            } else if (*val == "yield") {
                result.options.wait_strategy = pipeline::ConsumerWaitStrategy::Yield;
            } else {
                result.ok = false;
                result.error_message = "Invalid --wait value: " + *val;
                return result;
            }
        } else if (arg == "--producer-core") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_int(*val, result.options.producer_cpu_core)) {
                result.ok = false;
                result.error_message = "Invalid --producer-core value";
                return result;
            }
        } else if (arg == "--consumer-core") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_int(*val, result.options.consumer_cpu_core)) {
                result.ok = false;
                result.error_message = "Invalid --consumer-core value";
                return result;
            }
        } else if (arg == "--output") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            result.options.output_file = *val;
        } else if (arg == "--input") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            result.options.input_file = *val;
        } else if (arg == "--replay-mode") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            if (*val == "max") {
                result.options.replay_mode = replay::ReplayMode::MaxThroughput;
            } else if (*val == "timed") {
                result.options.replay_mode = replay::ReplayMode::Timed;
            } else {
                result.ok = false;
                result.error_message = "Invalid --replay-mode value: " + *val;
                return result;
            }
        } else if (arg == "--speed") {
            const std::string* val = require_value(i, arg);
            if (!val || !parse_double(*val, result.options.replay_speed) ||
                result.options.replay_speed <= 0.0) {
                result.ok = false;
                result.error_message = "Invalid --speed value (must be positive number)";
                return result;
            }
        } else if (arg == "--csv") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            result.options.csv_path = *val;
        } else if (arg == "--md") {
            const std::string* val = require_value(i, arg);
            if (!val) {
                return result;
            }
            result.options.md_path = *val;
        } else {
            result.ok = false;
            result.error_message = "Unknown argument: " + arg;
            return result;
        }
    }

    if (result.options.mode == CliMode::Replay && result.options.input_file.empty()) {
        result.ok = false;
        result.error_message = "Replay mode requires --input <path>";
    }

    return result;
}

int run_cli(const CliOptions& options, std::ostream& out, std::ostream& err) {
    try {
        switch (options.mode) {
            case CliMode::Help:
                out << cli_usage();
                return 0;
            case CliMode::Version:
                out << engine_name() << " v" << engine_version() << '\n'
                    << "CPU cores: " << available_cpu_cores() << '\n'
                    << "std::atomic<std::size_t> lock-free: " << std::boolalpha
                    << std::atomic<std::size_t>::is_always_lock_free << '\n';
                return 0;
            case CliMode::Run:
                if (options.queue == QueueSelection::Spsc) {
                    return execute_pipeline_mode<concurrency::SpscRingBuffer>(
                        options, "SpscRingBuffer Pipeline", out);
                }
                return execute_pipeline_mode<concurrency::MutexRingBuffer>(
                    options, "MutexRingBuffer Pipeline", out);
            case CliMode::Record:
                return execute_record_mode(options, out);
            case CliMode::Replay:
                return execute_replay_mode(options, out);
            case CliMode::Benchmark:
                return execute_benchmark_mode(options, out);
            default:
                err << "Unsupported CLI mode\n";
                return 1;
        }
    } catch (const std::exception& ex) {
        err << "Error: " << ex.what() << '\n';
        return 1;
    }
}

}