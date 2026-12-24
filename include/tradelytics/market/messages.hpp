#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "tradelytics/core/clock.hpp"
#include "tradelytics/core/version.hpp"
#include "tradelytics/market/types.hpp"

namespace tradelytics::market {

struct TradePayload {
    Price price{0};
    Quantity quantity{0};
    std::uint64_t trade_id{0};
    Side aggressor_side{Side::Unknown};
    std::array<std::uint8_t, 7> padding{};
};

struct QuotePayload {
    Price bid_price{0};
    Price ask_price{0};
    Quantity bid_quantity{0};
    Quantity ask_quantity{0};
};

struct SnapshotPayload {
    Price bid_price{0};
    Price ask_price{0};
    Price last_trade_price{0};
    std::uint32_t bid_quantity{0};
    std::uint32_t ask_quantity{0};
};

union MarketPayload {
    TradePayload trade;
    QuotePayload quote;
    SnapshotPayload snapshot;

    constexpr MarketPayload() noexcept : trade{} {}
};

struct alignas(core::kCacheLineSize) MarketMessage {
    SequenceNumber sequence_number{0};
    core::TimestampNs exchange_timestamp_ns{0};
    core::TimestampNs ingest_timestamp_ns{0};
    InstrumentId instrument_id{0};
    MessageType type{MessageType::Unknown};
    std::uint8_t flags{0};
    std::uint16_t reserved{0};
    MarketPayload payload{};
};

static_assert(sizeof(TradePayload) == 32);
static_assert(sizeof(QuotePayload) == 32);
static_assert(sizeof(SnapshotPayload) == 32);
static_assert(sizeof(MarketPayload) == 32);
static_assert(sizeof(MarketMessage) == core::kCacheLineSize);
static_assert(alignof(MarketMessage) == core::kCacheLineSize);
static_assert(std::is_trivially_copyable_v<MarketMessage>);
static_assert(std::is_standard_layout_v<MarketMessage>);

[[nodiscard]] constexpr MarketMessage make_trade(
    SequenceNumber sequence_number,
    core::TimestampNs exchange_timestamp_ns,
    core::TimestampNs ingest_timestamp_ns,
    InstrumentId instrument_id,
    Price price,
    Quantity quantity,
    std::uint64_t trade_id,
    Side aggressor_side) noexcept {
    MarketMessage msg{};
    msg.sequence_number = sequence_number;
    msg.exchange_timestamp_ns = exchange_timestamp_ns;
    msg.ingest_timestamp_ns = ingest_timestamp_ns;
    msg.instrument_id = instrument_id;
    msg.type = MessageType::Trade;
    msg.payload.trade = TradePayload{price, quantity, trade_id, aggressor_side, {}};
    return msg;
}

[[nodiscard]] constexpr MarketMessage make_quote(
    SequenceNumber sequence_number,
    core::TimestampNs exchange_timestamp_ns,
    core::TimestampNs ingest_timestamp_ns,
    InstrumentId instrument_id,
    Price bid_price,
    Price ask_price,
    Quantity bid_quantity,
    Quantity ask_quantity) noexcept {
    MarketMessage msg{};
    msg.sequence_number = sequence_number;
    msg.exchange_timestamp_ns = exchange_timestamp_ns;
    msg.ingest_timestamp_ns = ingest_timestamp_ns;
    msg.instrument_id = instrument_id;
    msg.type = MessageType::Quote;
    msg.payload.quote = QuotePayload{bid_price, ask_price, bid_quantity, ask_quantity};
    return msg;
}

[[nodiscard]] constexpr MarketMessage make_snapshot(
    SequenceNumber sequence_number,
    core::TimestampNs exchange_timestamp_ns,
    core::TimestampNs ingest_timestamp_ns,
    InstrumentId instrument_id,
    Price bid_price,
    Price ask_price,
    Price last_trade_price,
    std::uint32_t bid_quantity,
    std::uint32_t ask_quantity) noexcept {
    MarketMessage msg{};
    msg.sequence_number = sequence_number;
    msg.exchange_timestamp_ns = exchange_timestamp_ns;
    msg.ingest_timestamp_ns = ingest_timestamp_ns;
    msg.instrument_id = instrument_id;
    msg.type = MessageType::Snapshot;
    msg.payload.snapshot =
        SnapshotPayload{bid_price, ask_price, last_trade_price, bid_quantity, ask_quantity};
    return msg;
}

[[nodiscard]] bool is_valid_message(const MarketMessage& msg) noexcept;

}