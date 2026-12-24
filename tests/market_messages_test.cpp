#include <type_traits>

#include <gtest/gtest.h>

#include "tradelytics/core/clock.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/types.hpp"

namespace {

using namespace tradelytics::core;
using namespace tradelytics::market;

TEST(MarketMessagesTest, MemoryLayoutMatchesSingleCacheLine) {
    EXPECT_EQ(sizeof(MarketMessage), 64U);
    EXPECT_EQ(alignof(MarketMessage), 64U);
    EXPECT_TRUE(std::is_trivially_copyable_v<MarketMessage>);
    EXPECT_TRUE(std::is_standard_layout_v<MarketMessage>);
}

TEST(MarketMessagesTest, FixedPointPriceConversionRoundTrip) {
    const Price p = to_fixed_price(152.3475);
    EXPECT_EQ(p, 1523475);
    EXPECT_DOUBLE_EQ(to_double_price(p), 152.3475);
    EXPECT_EQ(to_fixed_price(0.0), 0);
}

TEST(MarketMessagesTest, TradeFactoryAndValidation) {
    const MarketMessage msg = make_trade(
        1U, 1000U, 1050U, 101U, to_fixed_price(185.50), 250U, 9991U, Side::Buy);

    EXPECT_EQ(msg.sequence_number, 1U);
    EXPECT_EQ(msg.exchange_timestamp_ns, 1000U);
    EXPECT_EQ(msg.ingest_timestamp_ns, 1050U);
    EXPECT_EQ(msg.instrument_id, 101U);
    EXPECT_EQ(msg.type, MessageType::Trade);
    EXPECT_EQ(msg.payload.trade.price, 1855000);
    EXPECT_EQ(msg.payload.trade.quantity, 250U);
    EXPECT_EQ(msg.payload.trade.trade_id, 9991U);
    EXPECT_EQ(msg.payload.trade.aggressor_side, Side::Buy);
    EXPECT_TRUE(is_valid_message(msg));
}

TEST(MarketMessagesTest, QuoteFactoryAndValidation) {
    const MarketMessage msg = make_quote(
        2U, 2000U, 2040U, 102U, to_fixed_price(99.95), to_fixed_price(100.05), 500U, 400U);

    EXPECT_EQ(msg.type, MessageType::Quote);
    EXPECT_EQ(msg.payload.quote.bid_price, 999500);
    EXPECT_EQ(msg.payload.quote.ask_price, 1000500);
    EXPECT_EQ(msg.payload.quote.bid_quantity, 500U);
    EXPECT_EQ(msg.payload.quote.ask_quantity, 400U);
    EXPECT_TRUE(is_valid_message(msg));
}

TEST(MarketMessagesTest, SnapshotFactoryAndValidation) {
    const MarketMessage msg = make_snapshot(
        3U, 3000U, 3020U, 103U, to_fixed_price(50.10), to_fixed_price(50.20),
        to_fixed_price(50.15), 1000U, 1200U);

    EXPECT_EQ(msg.type, MessageType::Snapshot);
    EXPECT_EQ(msg.payload.snapshot.last_trade_price, 501500);
    EXPECT_EQ(msg.payload.snapshot.bid_quantity, 1000U);
    EXPECT_EQ(msg.payload.snapshot.ask_quantity, 1200U);
    EXPECT_TRUE(is_valid_message(msg));
}

TEST(MarketMessagesTest, RejectsInvalidMessages) {
    const MarketMessage unknown{};
    EXPECT_FALSE(is_valid_message(unknown));

    const MarketMessage zero_instrument =
        make_trade(1U, 100U, 100U, 0U, 10000, 10U, 1U, Side::Buy);
    EXPECT_FALSE(is_valid_message(zero_instrument));

    const MarketMessage zero_qty_trade =
        make_trade(1U, 100U, 100U, 1U, 10000, 0U, 1U, Side::Sell);
    EXPECT_FALSE(is_valid_message(zero_qty_trade));

    const MarketMessage crossed_quote =
        make_quote(2U, 100U, 100U, 1U, 1050000, 1040000, 100U, 100U);
    EXPECT_FALSE(is_valid_message(crossed_quote));
}

TEST(MarketMessagesTest, EnumToStringMappings) {
    EXPECT_EQ(to_string(MessageType::Trade), "Trade");
    EXPECT_EQ(to_string(MessageType::Quote), "Quote");
    EXPECT_EQ(to_string(MessageType::Snapshot), "Snapshot");
    EXPECT_EQ(to_string(MessageType::Unknown), "Unknown");
    EXPECT_EQ(to_string(Side::Buy), "Buy");
    EXPECT_EQ(to_string(Side::Sell), "Sell");
    EXPECT_EQ(to_string(Side::Unknown), "Unknown");
}

TEST(MarketMessagesTest, MonotonicClockIsNonDecreasing) {
    const TimestampNs t1 = monotonic_now_ns();
    const TimestampNs t2 = monotonic_now_ns();
    EXPECT_GT(t1, 0U);
    EXPECT_GE(t2, t1);
}

}