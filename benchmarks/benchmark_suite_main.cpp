#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <string_view>

#include "tradelytics/benchmarking/benchmark_runner.hpp"

int main(int argc, char** argv) {
    bool quick_mode = true;
    int producer_core = -1;
    int consumer_core = -1;
    std::filesystem::path csv_path = "reports/benchmark_results.csv";
    std::filesystem::path md_path = "reports/benchmark_report.md";

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "--full") {
            quick_mode = false;
        } else if (arg == "--quick") {
            quick_mode = true;
        } else if (arg == "--csv" && (i + 1) < argc) {
            csv_path = argv[++i];
        } else if (arg == "--md" && (i + 1) < argc) {
            md_path = argv[++i];
        } else if (arg == "--producer-core" && (i + 1) < argc) {
            producer_core = std::atoi(argv[++i]);
        } else if (arg == "--consumer-core" && (i + 1) < argc) {
            consumer_core = std::atoi(argv[++i]);
        } else {
            std::cerr << "Usage: tradelytics_benchmark_suite [--quick|--full] "
                      << "[--csv <path>] [--md <path>] "
                      << "[--producer-core <id>] [--consumer-core <id>]\n";
            return 1;
        }
    }

    const auto scenarios = tradelytics::benchmarking::default_benchmark_scenarios(
        quick_mode, producer_core, consumer_core);

    std::cout << "Running " << scenarios.size() << " scenarios ("
              << (quick_mode ? "quick" : "full") << " mode)...\n";

    const auto results = tradelytics::benchmarking::run_benchmark_suite(scenarios);
    std::cout << '\n' << tradelytics::benchmarking::format_terminal_summary(results);

    tradelytics::benchmarking::write_csv_report(results, csv_path);
    tradelytics::benchmarking::write_markdown_report(results, md_path);

    std::cout << "\nSaved CSV report to: " << csv_path.string() << '\n';
    std::cout << "Saved Markdown report to: " << md_path.string() << '\n';
    return 0;
}