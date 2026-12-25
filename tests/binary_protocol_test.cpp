#include <array>
#include <cstdint>
#include <span>

#include <gtest/gtest.h>

#include "tradelytics/market/messages.hpp"
#include "tradelytics/protocol/binary_protocol.hpp"

namespace {

using namespace tradelytics::market;
using namespace tradelytics::protocol;

TEST(BinaryProtocolTest, Crc32MatchesCanonicalIeee8023Vector) {
    const std::array<std::uint8_t, 9> check_bytes{
        '1', '2', '3', '4', '5', '6', '7', '8', '9'};
    EXPECT_EQ(compute_crc32(check_bytes), 0xCBF43926U);

    const std::array<std::uint8_t, 0> empty{};
    EXPECT_EQ(compute_crc32(empty), 0x00000000U);
}

TEST(BinaryProtocolTest, RoundTripTradeMessage) {
    MarketMessage original = make_trade(
        42U, 1000000U, 1000250U, 7U, to_fixed_price(245.675), 350U, 987654321U, Side::Sell);
    original.flags = 0x05U;
    original.reserved = 0x1234U;

    std::array<std::uint8_t, kMaxFrameSize> buf{};
    const EncodeResult enc = encode(original, buf);
    ASSERT_TRUE(enc.ok());
    EXPECT_EQ(enc.bytes_written, kHeaderSize + kTradePayloadSize + kChecksumSize);

    const DecodeResult dec = decode(std::span<const std::uint8_t>(buf.data(), enc.bytes_written));
    ASSERT_TRUE(dec.ok());
    EXPECT_EQ(dec.bytes_consumed, enc.bytes_written);
    EXPECT_EQ(dec.message.sequence_number, original.sequence_number);
    EXPECT_EQ(dec.message.exchange_timestamp_ns, original.exchange_timestamp_ns);
    EXPECT_EQ(dec.message.ingest_timestamp_ns, original.ingest_timestamp_ns);
    EXPECT_EQ(dec.message.instrument_id, original.instrument_id);
    EXPECT_EQ(dec.message.type, MessageType::Trade);
    EXPECT_EQ(dec.message.flags, original.flags);
    EXPECT_EQ(dec.message.reserved, original.reserved);
    EXPECT_EQ(dec.message.payload.trade.price, original.payload.trade.price);
    EXPECT_EQ(dec.message.payload.trade.quantity, original.payload.trade.quantity);
    EXPECT_EQ(dec.message.payload.trade.trade_id, original.payload.trade.trade_id);
    EXPECT_EQ(dec.message.payload.trade.aggressor_side, Side::Sell);
}

TEST(BinaryProtocolTest, RoundTripQuoteMessage) {
    const MarketMessage original = make_quote(
        100U, 5000000U, 5000100U, 12U, to_fixed_price(99.90), to_fixed_price(100.10), 1200U, 950U);

    EncodedFrame frame{};
    const EncodeResult enc = encode_frame(original, frame);
    ASSERT_TRUE(enc.ok());
    EXPECT_EQ(frame.length, kHeaderSize + kQuotePayloadSize + kChecksumSize);

    const DecodeResult dec = decode_frame(frame);
    ASSERT_TRUE(dec.ok());
    EXPECT_EQ(dec.message.type, MessageType::Quote);
    EXPECT_EQ(dec.message.payload.quote.bid_price, original.payload.quote.bid_price);
    EXPECT_EQ(dec.message.payload.quote.ask_price, original.payload.quote.ask_price);
    EXPECT_EQ(dec.message.payload.quote.bid_quantity, original.payload.quote.bid_quantity);
    EXPECT_EQ(dec.message.payload.quote.ask_quantity, original.payload.quote.ask_quantity);
}

TEST(BinaryProtocolTest, RoundTripSnapshotMessage) {
    const MarketMessage original = make_snapshot(
        500U, 9000000U, 9000500U, 3U, to_fixed_price(412.25), to_fixed_price(412.50),
        to_fixed_price(412.30), 4000U, 3800U);

    EncodedFrame frame{};
    const EncodeResult enc = encode_frame(original, frame);
    ASSERT_TRUE(enc.ok());
    EXPECT_EQ(frame.length, kHeaderSize + kSnapshotPayloadSize + kChecksumSize);

    const DecodeResult dec = decode_frame(frame);
    ASSERT_TRUE(dec.ok());
    EXPECT_EQ(dec.message.type, MessageType::Snapshot);
    EXPECT_EQ(dec.message.payload.snapshot.bid_price, original.payload.snapshot.bid_price);
    EXPECT_EQ(dec.message.payload.snapshot.ask_price, original.payload.snapshot.ask_price);
    EXPECT_EQ(dec.message.payload.snapshot.last_trade_price, original.payload.snapshot.last_trade_price);
    EXPECT_EQ(dec.message.payload.snapshot.bid_quantity, original.payload.snapshot.bid_quantity);
    EXPECT_EQ(dec.message.payload.snapshot.ask_quantity, original.payload.snapshot.ask_quantity);
}

TEST(BinaryProtocolTest, UsesExplicitBigEndianWireEncoding) {
    const MarketMessage msg = make_trade(
        0x0102030405060708ULL, 100U, 200U, 0x0A0B0C0DU, 0x0000000000102030LL, 10U, 1U, Side::Buy);

    std::array<std::uint8_t, kMaxFrameSize> buf{};
    const EncodeResult enc = encode(msg, buf);
    ASSERT_TRUE(enc.ok());

    EXPECT_EQ(buf[0], 0x54U);
    EXPECT_EQ(buf[1], 0x4CU);
    EXPECT_EQ(buf[2], kProtocolVersion);
    EXPECT_EQ(buf[3], static_cast<std::uint8_t>(MessageType::Trade));

    EXPECT_EQ(buf[8], 0x0AU);
    EXPECT_EQ(buf[9], 0x0BU);
    EXPECT_EQ(buf[10], 0x0CU);
    EXPECT_EQ(buf[11], 0x0DU);

    EXPECT_EQ(buf[12], 0x01U);
    EXPECT_EQ(buf[19], 0x08U);

    EXPECT_EQ(buf[kHeaderSize + 5], 0x10U);
    EXPECT_EQ(buf[kHeaderSize + 6], 0x20U);
    EXPECT_EQ(buf[kHeaderSize + 7], 0x30U);
}

TEST(BinaryProtocolTest, RejectsInvalidMessageAndSmallBufferOnEncode) {
    const MarketMessage invalid{};
    std::array<std::uint8_t, kMaxFrameSize> buf{};
    EXPECT_EQ(encode(invalid, buf).error, ProtocolError::InvalidPayloadData);

    const MarketMessage valid =
        make_quote(1U, 10U, 20U, 1U, to_fixed_price(10.0), to_fixed_price(11.0), 100U, 100U);
    std::array<std::uint8_t, 32> tiny{};
    EXPECT_EQ(encode(valid, tiny).error, ProtocolError::BufferTooSmall);
}

TEST(BinaryProtocolTest, RejectsTruncatedInputBuffers) {
    const MarketMessage valid =
        make_trade(1U, 10U, 20U, 1U, to_fixed_price(50.0), 10U, 1U, Side::Buy);
    EncodedFrame frame{};
    ASSERT_TRUE(encode_frame(valid, frame).ok());

    EXPECT_EQ(decode(frame.view().subspan(0U, 10U)).error, ProtocolError::BufferTooSmall);
    EXPECT_EQ(
        decode(frame.view().subspan(0U, frame.length - 1U)).error,
        ProtocolError::BufferTooSmall);
}

TEST(BinaryProtocolTest, RejectsBadMagicAndUnsupportedVersion) {
    const MarketMessage valid =
        make_trade(1U, 10U, 20U, 1U, to_fixed_price(50.0), 10U, 1U, Side::Buy);
    EncodedFrame frame{};
    ASSERT_TRUE(encode_frame(valid, frame).ok());

    EncodedFrame bad_magic = frame;
    bad_magic.bytes[0] = 0x00U;
    EXPECT_EQ(decode_frame(bad_magic).error, ProtocolError::InvalidMagic);

    EncodedFrame bad_version = frame;
    bad_version.bytes[2] = 99U;
    EXPECT_EQ(decode_frame(bad_version).error, ProtocolError::UnsupportedVersion);
}

TEST(BinaryProtocolTest, RejectsUnknownMessageTypeAndBadPayloadLength) {
    const MarketMessage valid =
        make_trade(1U, 10U, 20U, 1U, to_fixed_price(50.0), 10U, 1U, Side::Buy);
    EncodedFrame frame{};
    ASSERT_TRUE(encode_frame(valid, frame).ok());

    EncodedFrame bad_type = frame;
    bad_type.bytes[3] = 77U;
    EXPECT_EQ(decode_frame(bad_type).error, ProtocolError::UnknownMessageType);

    EncodedFrame bad_len = frame;
    bad_len.bytes[5] = 16U;
    EXPECT_EQ(decode_frame(bad_len).error, ProtocolError::InvalidPayloadLength);
}

TEST(BinaryProtocolTest, DetectsBitFlipViaChecksum) {
    const MarketMessage valid =
        make_quote(1U, 10U, 20U, 1U, to_fixed_price(100.0), to_fixed_price(100.5), 200U, 300U);
    EncodedFrame frame{};
    ASSERT_TRUE(encode_frame(valid, frame).ok());

    frame.bytes[kHeaderSize + 3] ^= 0x01U;
    EXPECT_EQ(decode_frame(frame).error, ProtocolError::ChecksumMismatch);
}

TEST(BinaryProtocolTest, DetectsSemanticallyInvalidPayloadWithValidChecksum) {
    const MarketMessage valid =
        make_quote(1U, 10U, 20U, 1U, to_fixed_price(100.0), to_fixed_price(100.5), 200U, 300U);
    EncodedFrame frame{};
    ASSERT_TRUE(encode_frame(valid, frame).ok());

    frame.bytes[8] = 0U;
    frame.bytes[9] = 0U;
    frame.bytes[10] = 0U;
    frame.bytes[11] = 0U;

    const std::size_t crc_offset = kHeaderSize + kQuotePayloadSize;
    const std::uint32_t new_crc =
        compute_crc32(std::span<const std::uint8_t>(frame.bytes.data(), crc_offset));
    frame.bytes[crc_offset + 0] = static_cast<std::uint8_t>((new_crc >> 24U) & 0xFFU);
    frame.bytes[crc_offset + 1] = static_cast<std::uint8_t>((new_crc >> 16U) & 0xFFU);
    frame.bytes[crc_offset + 2] = static_cast<std::uint8_t>((new_crc >> 8U) & 0xFFU);
    frame.bytes[crc_offset + 3] = static_cast<std::uint8_t>(new_crc & 0xFFU);

    EXPECT_EQ(decode_frame(frame).error, ProtocolError::InvalidPayloadData);
}

}