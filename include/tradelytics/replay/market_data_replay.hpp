#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <thread>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/pipeline/sequence_tracker.hpp"
#include "tradelytics/protocol/binary_protocol.hpp"

namespace tradelytics::replay {

inline constexpr std::uint32_t kRecordingMagic = 0x544C5243U;
inline constexpr std::uint16_t kRecordingVersion = 1U;
inline constexpr std::size_t kRecordingHeaderSize = 16U;

enum class ReplayMode : std::uint8_t {
    MaxThroughput = 0,
    Timed = 1
};

struct ReplayConfig {
    ReplayMode mode{ReplayMode::MaxThroughput};
    double speed_multiplier{1.0};
    bool validate_sequence{true};
    market::SequenceNumber initial_expected_sequence{1U};
    bool stop_on_corrupt_record{true};
};

struct ReplayStats {
    std::uint64_t records_read{0U};
    std::uint64_t messages_decoded{0U};
    std::uint64_t decode_errors{0U};
    std::uint64_t sequence_gaps{0U};
    std::uint64_t missing_messages{0U};
    std::uint64_t duplicate_messages{0U};
    std::uint64_t out_of_order_messages{0U};
    core::TimestampNs elapsed_ns{0U};
    bool truncated_record{false};

    [[nodiscard]] double messages_per_sec() const noexcept {
        if (elapsed_ns == 0U || messages_decoded == 0U) {
            return 0.0;
        }
        return (static_cast<double>(messages_decoded) * 1e9) / static_cast<double>(elapsed_ns);
    }
};

class MarketDataRecorder {
public:
    explicit MarketDataRecorder(const std::filesystem::path& file_path);
    ~MarketDataRecorder() noexcept;

    MarketDataRecorder(const MarketDataRecorder&) = delete;
    MarketDataRecorder& operator=(const MarketDataRecorder&) = delete;
    MarketDataRecorder(MarketDataRecorder&&) = delete;
    MarketDataRecorder& operator=(MarketDataRecorder&&) = delete;

    [[nodiscard]] bool write_message(const market::MarketMessage& message);
    [[nodiscard]] bool write_frame(const protocol::EncodedFrame& frame);
    void flush();
    void close() noexcept;

    [[nodiscard]] bool is_open() const noexcept;
    [[nodiscard]] std::uint64_t records_written() const noexcept;
    [[nodiscard]] std::uint64_t bytes_written() const noexcept;

private:
    std::ofstream stream_;
    std::uint64_t records_written_{0U};
    std::uint64_t bytes_written_{0U};
};

class MarketDataReplayer {
public:
    explicit MarketDataReplayer(const std::filesystem::path& file_path);

    MarketDataReplayer(const MarketDataReplayer&) = delete;
    MarketDataReplayer& operator=(const MarketDataReplayer&) = delete;
    MarketDataReplayer(MarketDataReplayer&&) = delete;
    MarketDataReplayer& operator=(MarketDataReplayer&&) = delete;

    void rewind();

    [[nodiscard]] ReplayStats replay(const ReplayConfig& config = {}) {
        return replay(config, [](const market::MarketMessage&) noexcept {});
    }

    template <typename MessageHandler>
    [[nodiscard]] ReplayStats replay(const ReplayConfig& config, MessageHandler&& handler) {
        ReplayStats stats{};
        pipeline::SequenceTracker tracker{config.initial_expected_sequence};
        protocol::EncodedFrame frame{};

        bool has_prev_ts = false;
        core::TimestampNs prev_exchange_ts_ns = 0U;
        core::TimestampNs prev_wall_ns = core::monotonic_now_ns();
        const core::TimestampNs start_ns = prev_wall_ns;

        while (true) {
            bool eof = false;
            bool truncated = false;
            if (!read_next_frame(frame, eof, truncated)) {
                if (truncated) {
                    stats.truncated_record = true;
                }
                break;
            }

            ++stats.records_read;
            const protocol::DecodeResult decoded = protocol::decode_frame(frame);
            if (!decoded.ok()) {
                ++stats.decode_errors;
                if (config.stop_on_corrupt_record) {
                    break;
                }
                continue;
            }

            if (config.mode == ReplayMode::Timed && config.speed_multiplier > 0.0) {
                if (has_prev_ts && decoded.message.exchange_timestamp_ns > prev_exchange_ts_ns) {
                    const std::uint64_t delta_ns =
                        decoded.message.exchange_timestamp_ns - prev_exchange_ts_ns;
                    const auto scaled_delay_ns = static_cast<std::uint64_t>(
                        static_cast<double>(delta_ns) / config.speed_multiplier);
                    const core::TimestampNs target_ns = prev_wall_ns + scaled_delay_ns;
                    wait_until_ns(target_ns);
                }
                prev_exchange_ts_ns = decoded.message.exchange_timestamp_ns;
                prev_wall_ns = core::monotonic_now_ns();
                has_prev_ts = true;
            }

            if (config.validate_sequence) {
                (void)tracker.on_sequence(decoded.message.sequence_number);
            }

            ++stats.messages_decoded;
            handler(decoded.message);
        }

        const core::TimestampNs end_ns = core::monotonic_now_ns();
        stats.elapsed_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0U;
        if (config.validate_sequence) {
            stats.sequence_gaps = tracker.gap_events();
            stats.missing_messages = tracker.missing_messages();
            stats.duplicate_messages = tracker.duplicate_messages();
            stats.out_of_order_messages = tracker.out_of_order_messages();
        }
        return stats;
    }

private:
    static void wait_until_ns(core::TimestampNs target_ns) noexcept {
        while (true) {
            const core::TimestampNs now_ns = core::monotonic_now_ns();
            if (now_ns >= target_ns) {
                return;
            }
            const std::uint64_t remaining_ns = target_ns - now_ns;
            if (remaining_ns > 2000000ULL) {
                std::this_thread::sleep_for(
                    std::chrono::nanoseconds(remaining_ns - 1000000ULL));
            } else {
                concurrency::cpu_relax();
            }
        }
    }

    [[nodiscard]] bool read_next_frame(
        protocol::EncodedFrame& out_frame,
        bool& eof,
        bool& truncated);

    std::ifstream stream_;
};

}