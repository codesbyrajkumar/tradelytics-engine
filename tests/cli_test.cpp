#include <filesystem>
#include <sstream>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "tradelytics/core/cli.hpp"

namespace {

using namespace tradelytics::core;

class TempCliFile {
public:
    explicit TempCliFile(const std::string& name)
        : path_(std::filesystem::temp_directory_path() / name) {
        std::filesystem::remove(path_);
    }

    ~TempCliFile() noexcept {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept {
        return path_;
    }

private:
    std::filesystem::path path_;
};

TEST(CliTest, ParsesValidRunArguments) {
    const CliParseResult res = parse_cli_args({
        "--mode", "run",
        "--queue", "mutex",
        "--messages", "25000",
        "--capacity", "4096",
        "--instruments", "6",
        "--seed", "99",
        "--regime", "highvol",
        "--backpressure", "yield",
        "--wait", "yield",
        "--no-latency"
    });

    ASSERT_TRUE(res.ok);
    EXPECT_EQ(res.options.mode, CliMode::Run);
    EXPECT_EQ(res.options.queue, QueueSelection::Mutex);
    EXPECT_EQ(res.options.message_count, 25000U);
    EXPECT_EQ(res.options.queue_capacity, 4096U);
    EXPECT_EQ(res.options.instrument_count, 6U);
    EXPECT_EQ(res.options.seed, 99U);
    EXPECT_EQ(res.options.regime, tradelytics::market::MarketRegime::HighVolatility);
    EXPECT_EQ(res.options.backpressure, tradelytics::concurrency::BackpressurePolicy::YieldWait);
    EXPECT_EQ(res.options.wait_strategy, tradelytics::pipeline::ConsumerWaitStrategy::Yield);
    EXPECT_FALSE(res.options.measure_latency);
}

TEST(CliTest, RejectsInvalidFlagsAndNonPowerOfTwoCapacity) {
    EXPECT_FALSE(parse_cli_args({"--unknown-flag"}).ok);
    EXPECT_FALSE(parse_cli_args({"--capacity", "100"}).ok);
    EXPECT_FALSE(parse_cli_args({"--messages", "0"}).ok);
    EXPECT_FALSE(parse_cli_args({"--mode", "replay"}).ok);
    EXPECT_FALSE(parse_cli_args({"--speed", "-2.0"}).ok);
}

TEST(CliTest, ExecutesVersionAndHelpModes) {
    std::ostringstream out;
    std::ostringstream err;

    const CliParseResult ver = parse_cli_args({"--version"});
    ASSERT_TRUE(ver.ok);
    EXPECT_EQ(run_cli(ver.options, out, err), 0);
    EXPECT_NE(out.str().find("tradelytics-engine"), std::string::npos);
    EXPECT_NE(out.str().find("lock-free: true"), std::string::npos);

    out.str("");
    const CliParseResult help = parse_cli_args({"--help"});
    ASSERT_TRUE(help.ok);
    EXPECT_EQ(run_cli(help.options, out, err), 0);
    EXPECT_NE(out.str().find("Usage:"), std::string::npos);
}

TEST(CliTest, ExecutesRunModeWithAnalyticsAndLatency) {
    const CliParseResult parsed = parse_cli_args({
        "--mode", "run",
        "--queue", "spsc",
        "--messages", "5000",
        "--capacity", "1024",
        "--instruments", "3"
    });
    ASSERT_TRUE(parsed.ok);

    std::ostringstream out;
    std::ostringstream err;
    EXPECT_EQ(run_cli(parsed.options, out, err), 0);
    EXPECT_TRUE(err.str().empty());
    EXPECT_NE(out.str().find("SpscRingBuffer Pipeline"), std::string::npos);
    EXPECT_NE(out.str().find("Market Microstructure Analytics"), std::string::npos);
}

TEST(CliTest, ExecutesRecordAndReplayEndToEnd) {
    TempCliFile temp("tradelytics_cli_recording.bin");

    const CliParseResult rec = parse_cli_args({
        "--mode", "record",
        "--messages", "2000",
        "--instruments", "4",
        "--output", temp.path().string()
    });
    ASSERT_TRUE(rec.ok);

    std::ostringstream out;
    std::ostringstream err;
    ASSERT_EQ(run_cli(rec.options, out, err), 0);
    EXPECT_TRUE(std::filesystem::exists(temp.path()));
    EXPECT_NE(out.str().find("Recording Complete"), std::string::npos);

    out.str("");
    const CliParseResult rep = parse_cli_args({
        "--mode", "replay",
        "--input", temp.path().string(),
        "--replay-mode", "max"
    });
    ASSERT_TRUE(rep.ok);
    ASSERT_EQ(run_cli(rep.options, out, err), 0);
    EXPECT_NE(out.str().find("Replay Complete"), std::string::npos);
    EXPECT_NE(out.str().find("Messages Decoded : 2000"), std::string::npos);
}

}