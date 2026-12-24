#pragma once

#include <cstdint>

#include "tradelytics/market/types.hpp"

namespace tradelytics::pipeline {

enum class SequenceStatus : std::uint8_t {
    Ok = 0,
    Gap = 1,
    Duplicate = 2,
    OutOfOrder = 3
};

struct SequenceCheckResult {
    SequenceStatus status{SequenceStatus::Ok};
    std::uint64_t missing_count{0U};
};

class SequenceTracker {
public:
    explicit constexpr SequenceTracker(market::SequenceNumber initial_expected = 1U) noexcept
        : expected_(initial_expected) {}

    [[nodiscard]] constexpr SequenceCheckResult on_sequence(
        market::SequenceNumber seq) noexcept {
        ++total_observed_;

        if (seq == expected_) {
            ++in_order_count_;
            last_sequence_ = seq;
            has_seen_any_ = true;
            expected_ = seq + 1U;
            return SequenceCheckResult{SequenceStatus::Ok, 0U};
        }

        if (seq > expected_) {
            const std::uint64_t missing = seq - expected_;
            ++gap_events_;
            missing_messages_ += missing;
            last_sequence_ = seq;
            has_seen_any_ = true;
            expected_ = seq + 1U;
            return SequenceCheckResult{SequenceStatus::Gap, missing};
        }

        if (has_seen_any_ && seq == last_sequence_) {
            ++duplicate_messages_;
            return SequenceCheckResult{SequenceStatus::Duplicate, 0U};
        }

        ++out_of_order_messages_;
        return SequenceCheckResult{SequenceStatus::OutOfOrder, 0U};
    }

    constexpr void reset(market::SequenceNumber initial_expected = 1U) noexcept {
        expected_ = initial_expected;
        last_sequence_ = 0U;
        has_seen_any_ = false;
        total_observed_ = 0U;
        in_order_count_ = 0U;
        gap_events_ = 0U;
        missing_messages_ = 0U;
        duplicate_messages_ = 0U;
        out_of_order_messages_ = 0U;
    }

    [[nodiscard]] constexpr market::SequenceNumber expected_sequence() const noexcept {
        return expected_;
    }

    [[nodiscard]] constexpr std::uint64_t total_observed() const noexcept {
        return total_observed_;
    }

    [[nodiscard]] constexpr std::uint64_t in_order_count() const noexcept {
        return in_order_count_;
    }

    [[nodiscard]] constexpr std::uint64_t gap_events() const noexcept {
        return gap_events_;
    }

    [[nodiscard]] constexpr std::uint64_t missing_messages() const noexcept {
        return missing_messages_;
    }

    [[nodiscard]] constexpr std::uint64_t duplicate_messages() const noexcept {
        return duplicate_messages_;
    }

    [[nodiscard]] constexpr std::uint64_t out_of_order_messages() const noexcept {
        return out_of_order_messages_;
    }

private:
    market::SequenceNumber expected_{1U};
    market::SequenceNumber last_sequence_{0U};
    bool has_seen_any_{false};
    std::uint64_t total_observed_{0U};
    std::uint64_t in_order_count_{0U};
    std::uint64_t gap_events_{0U};
    std::uint64_t missing_messages_{0U};
    std::uint64_t duplicate_messages_{0U};
    std::uint64_t out_of_order_messages_{0U};
};

}