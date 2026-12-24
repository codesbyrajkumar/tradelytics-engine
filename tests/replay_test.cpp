#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/replay/market_data_replay.hpp"

namespace {

using namespace tradelytics::analytics;
using namespace tradelytics::market;
using namespace tradelytics::replay;

class TempRecordingFile {
public:
    explicit TempRecordingFile(const std::string& name)
        : path_(std::filesystem::temp_directory_path() / name) {
        std::filesystem::remove(path_);
    }

    ~TempRecordingFile() noexcept {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept {
        return path_;
    }

private:
    std::filesystem::path path_;
};

TEST(ReplayTest, RecordsAndReplaysDeterministicSequenceAtMaxThroughput) {
    TempRecordingFile temp("tradelytics_replay_max.bin");

    SyntheticFeedConfig cfg{};
    cfg.seed = 42U;
    cfg.instrument_count = 4U;
    cfg.message_count = 5000U;
    cfg.snapshot_interval = 250U;

    SyntheticFeedGenerator gen(cfg);
    std::vector<MarketMessage> recorded;
    recorded.reserve(cfg.message_count);

    {
        MarketDataRecorder recorder(temp.path());
        while (gen.has_next()) {
            const MarketMessage msg = gen.next(10000U + gen.produced_count());
            ASSERT_TRUE(recorder.write_message(msg));
            recorded.push_back(msg);
        }
        EXPECT_EQ(recorder.records_written(), cfg.message_count);
        EXPECT_GT(recorder.bytes_written(), kRecordingHeaderSize);
    }

    MarketDataReplayer replayer(temp.path());
    std::vector<MarketMessage> replayed;
    replayed.reserve(cfg.message_count);

    const ReplayStats stats = replayer.replay(
        ReplayConfig{ReplayMode::MaxThroughput, 1.0, true, 1U, true},
        [&replayed](const MarketMessage& msg) {
            replayed.push_back(msg);
        });

    ASSERT_EQ(replayed.size(), recorded.size());
    EXPECT_EQ(stats.records_read, cfg.message_count);
    EXPECT_EQ(stats.messages_decoded, cfg.message_count);
    EXPECT_EQ(stats.decode_errors, 0U);
    EXPECT_EQ(stats.sequence_gaps, 0U);
    EXPECT_EQ(stats.missing_messages, 0U);
    EXPECT_EQ(stats.duplicate_messages, 0U);
    EXPECT_EQ(stats.out_of_order_messages, 0U);
    EXPECT_FALSE(stats.truncated_record);
    EXPECT_GT(stats.messages_per_sec(), 0.0);

    for (std::size_t i = 0U; i < recorded.size(); ++i) {
        EXPECT_EQ(replayed[i].sequence_number, recorded[i].sequence_number);
        EXPECT_EQ(replayed[i].instrument_id, recorded[i].instrument_id);
        EXPECT_EQ(replayed[i].type, recorded[i].type);
        EXPECT_EQ(replayed[i].exchange_timestamp_ns, recorded[i].exchange_timestamp_ns);
    }
}

TEST(ReplayTest, RewindAndReplayProducesIdenticalMicrostructureAnalytics) {
    TempRecordingFile temp("tradelytics_replay_analytics.bin");

    SyntheticFeedConfig cfg{};
    cfg.seed = 9001U;
    cfg.instrument_count = 3U;
    cfg.message_count = 2000U;
    cfg.snapshot_interval = 200U;

    SyntheticFeedGenerator gen(cfg);
    MicrostructureEngine live_analytics(8U);

    {
        MarketDataRecorder recorder(temp.path());
        while (gen.has_next()) {
            const MarketMessage msg = gen.next(1000U);
            ASSERT_TRUE(recorder.write_message(msg));
            live_analytics.on_message(msg);
        }
    }

    MarketDataReplayer replayer(temp.path());
    MicrostructureEngine replay_one(8U);
    const ReplayStats s1 = replayer.replay(
        ReplayConfig{},
        [&replay_one](const MarketMessage& msg) noexcept {
            replay_one.on_message(msg);
        });
    EXPECT_EQ(s1.messages_decoded, cfg.message_count);

    replayer.rewind();
    MicrostructureEngine replay_two(8U);
    const ReplayStats s2 = replayer.replay(
        ReplayConfig{},
        [&replay_two](const MarketMessage& msg) noexcept {
            replay_two.on_message(msg);
        });
    EXPECT_EQ(s2.messages_decoded, cfg.message_count);

    for (InstrumentId id = 1U; id <= 3U; ++id) {
        const InstrumentAnalytics& a = live_analytics.instrument(id);
        const InstrumentAnalytics& b = replay_one.instrument(id);
        const InstrumentAnalytics& c = replay_two.instrument(id);

        EXPECT_EQ(a.total_messages, b.total_messages);
        EXPECT_EQ(a.total_messages, c.total_messages);
        EXPECT_EQ(a.trade_count, b.trade_count);
        EXPECT_EQ(a.total_traded_volume, b.total_traded_volume);
        EXPECT_DOUBLE_EQ(a.vwap(), b.vwap());
        EXPECT_DOUBLE_EQ(a.vwap(), c.vwap());
        EXPECT_DOUBLE_EQ(a.midprice(), b.midprice());
        EXPECT_DOUBLE_EQ(a.microprice(), c.microprice());
    }
}

TEST(ReplayTest, TimedReplayHonorsSpeedMultiplier) {
    TempRecordingFile temp("tradelytics_replay_timed.bin");

    {
        MarketDataRecorder recorder(temp.path());
        for (std::uint64_t i = 1U; i <= 11U; ++i) {
            const MarketMessage msg = make_trade(
                i,
                i * 2000000ULL,
                i * 2000000ULL,
                1U,
                to_fixed_price(100.0),
                10U,
                i,
                Side::Buy);
            ASSERT_TRUE(recorder.write_message(msg));
        }
    }

    MarketDataReplayer replayer(temp.path());
    const ReplayStats normal_stats =
        replayer.replay(ReplayConfig{ReplayMode::Timed, 1.0, true, 1U, true});
    EXPECT_EQ(normal_stats.messages_decoded, 11U);
    EXPECT_GE(normal_stats.elapsed_ns, 18000000ULL);

    replayer.rewind();
    const ReplayStats fast_stats =
        replayer.replay(ReplayConfig{ReplayMode::Timed, 4.0, true, 1U, true});
    EXPECT_EQ(fast_stats.messages_decoded, 11U);
    EXPECT_GE(fast_stats.elapsed_ns, 4000000ULL);
    EXPECT_LT(fast_stats.elapsed_ns, normal_stats.elapsed_ns);
}

TEST(ReplayTest, ValidatesSequenceGapsDuplicatesAndOutOfOrder) {
    TempRecordingFile temp("tradelytics_replay_seq.bin");

    {
        MarketDataRecorder recorder(temp.path());
        const std::vector<SequenceNumber> seqs{1U, 2U, 2U, 5U, 4U};
        for (std::size_t i = 0U; i < seqs.size(); ++i) {
            const MarketMessage msg = make_quote(
                seqs[i],
                1000U + i,
                1000U + i,
                1U,
                to_fixed_price(50.0),
                to_fixed_price(50.1),
                100U,
                100U);
            ASSERT_TRUE(recorder.write_message(msg));
        }
    }

    MarketDataReplayer replayer(temp.path());
    const ReplayStats stats =
        replayer.replay(ReplayConfig{ReplayMode::MaxThroughput, 1.0, true, 1U, true});

    EXPECT_EQ(stats.messages_decoded, 5U);
    EXPECT_EQ(stats.sequence_gaps, 1U);
    EXPECT_EQ(stats.missing_messages, 2U);
    EXPECT_EQ(stats.duplicate_messages, 1U);
    EXPECT_EQ(stats.out_of_order_messages, 1U);
}

TEST(ReplayTest, RejectsMissingFileAndInvalidHeader) {
    EXPECT_THROW(
        MarketDataReplayer("/tmp/tradelytics_does_not_exist_99999.bin"),
        std::runtime_error);

    TempRecordingFile bad("tradelytics_replay_bad_hdr.bin");
    {
        std::ofstream out(bad.path(), std::ios::binary | std::ios::trunc);
        const char garbage[16] = {'B', 'A', 'D', '!', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
        out.write(garbage, 16);
    }
    EXPECT_THROW(MarketDataReplayer(bad.path()), std::runtime_error);
}

TEST(ReplayTest, DetectsCorruptedRecordViaCrc32) {
    TempRecordingFile temp("tradelytics_replay_corrupt.bin");

    {
        MarketDataRecorder recorder(temp.path());
        ASSERT_TRUE(recorder.write_message(
            make_trade(1U, 100U, 100U, 1U, to_fixed_price(10.0), 10U, 1U, Side::Buy)));
        ASSERT_TRUE(recorder.write_message(
            make_trade(2U, 200U, 200U, 1U, to_fixed_price(10.5), 20U, 2U, Side::Sell)));
    }

    {
        std::fstream file(temp.path(), std::ios::binary | std::ios::in | std::ios::out);
        file.seekp(static_cast<std::streamoff>(kRecordingHeaderSize + 20U));
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 0x01;
        file.seekp(static_cast<std::streamoff>(kRecordingHeaderSize + 20U));
        file.write(&byte, 1);
    }

    MarketDataReplayer replayer(temp.path());
    const ReplayStats stats =
        replayer.replay(ReplayConfig{ReplayMode::MaxThroughput, 1.0, true, 1U, true});

    EXPECT_EQ(stats.records_read, 1U);
    EXPECT_EQ(stats.messages_decoded, 0U);
    EXPECT_EQ(stats.decode_errors, 1U);
}

TEST(ReplayTest, DetectsTruncatedTrailingRecord) {
    TempRecordingFile temp("tradelytics_replay_trunc.bin");

    {
        MarketDataRecorder recorder(temp.path());
        ASSERT_TRUE(recorder.write_message(
            make_trade(1U, 100U, 100U, 1U, to_fixed_price(10.0), 10U, 1U, Side::Buy)));
        ASSERT_TRUE(recorder.write_message(
            make_trade(2U, 200U, 200U, 1U, to_fixed_price(10.5), 20U, 2U, Side::Sell)));
    }

    const std::uintmax_t original_size = std::filesystem::file_size(temp.path());
    std::filesystem::resize_file(temp.path(), original_size - 5U);

    MarketDataReplayer replayer(temp.path());
    const ReplayStats stats =
        replayer.replay(ReplayConfig{ReplayMode::MaxThroughput, 1.0, true, 1U, true});

    EXPECT_EQ(stats.records_read, 1U);
    EXPECT_EQ(stats.messages_decoded, 1U);
    EXPECT_TRUE(stats.truncated_record);
}

}