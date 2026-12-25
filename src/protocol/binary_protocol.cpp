#include "tradelytics/protocol/binary_protocol.hpp"

#include <array>

namespace tradelytics::protocol {

namespace {

constexpr std::array<std::array<std::uint32_t, 256>, 8> make_crc32_tables() noexcept {
    std::array<std::array<std::uint32_t, 256>, 8> tables{};
    for (std::uint32_t i = 0U; i < 256U; ++i) {
        std::uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            if ((crc & 1U) != 0U) {
                crc = (crc >> 1U) ^ 0xEDB88320U;
            } else {
                crc >>= 1U;
            }
        }
        tables[0][i] = crc;
    }

    for (std::size_t slice = 1U; slice < 8U; ++slice) {
        for (std::uint32_t i = 0U; i < 256U; ++i) {
            const std::uint32_t prev = tables[slice - 1U][i];
            tables[slice][i] = (prev >> 8U) ^ tables[0][prev & 0xFFU];
        }
    }

    return tables;
}

inline constexpr std::array<std::array<std::uint32_t, 256>, 8> kCrc32Tables =
    make_crc32_tables();

constexpr std::uint32_t read_le32(const std::uint8_t* src) noexcept {
    return static_cast<std::uint32_t>(src[0]) |
           (static_cast<std::uint32_t>(src[1]) << 8U) |
           (static_cast<std::uint32_t>(src[2]) << 16U) |
           (static_cast<std::uint32_t>(src[3]) << 24U);
}

constexpr void write_be16(std::uint8_t* dst, std::uint16_t value) noexcept {
    dst[0] = static_cast<std::uint8_t>((value >> 8U) & 0xFFU);
    dst[1] = static_cast<std::uint8_t>(value & 0xFFU);
}

constexpr void write_be32(std::uint8_t* dst, std::uint32_t value) noexcept {
    dst[0] = static_cast<std::uint8_t>((value >> 24U) & 0xFFU);
    dst[1] = static_cast<std::uint8_t>((value >> 16U) & 0xFFU);
    dst[2] = static_cast<std::uint8_t>((value >> 8U) & 0xFFU);
    dst[3] = static_cast<std::uint8_t>(value & 0xFFU);
}

constexpr void write_be64(std::uint8_t* dst, std::uint64_t value) noexcept {
    dst[0] = static_cast<std::uint8_t>((value >> 56U) & 0xFFU);
    dst[1] = static_cast<std::uint8_t>((value >> 48U) & 0xFFU);
    dst[2] = static_cast<std::uint8_t>((value >> 40U) & 0xFFU);
    dst[3] = static_cast<std::uint8_t>((value >> 32U) & 0xFFU);
    dst[4] = static_cast<std::uint8_t>((value >> 24U) & 0xFFU);
    dst[5] = static_cast<std::uint8_t>((value >> 16U) & 0xFFU);
    dst[6] = static_cast<std::uint8_t>((value >> 8U) & 0xFFU);
    dst[7] = static_cast<std::uint8_t>(value & 0xFFU);
}

constexpr std::uint16_t read_be16(const std::uint8_t* src) noexcept {
    return static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(src[0]) << 8U) |
        static_cast<std::uint16_t>(src[1]));
}

constexpr std::uint32_t read_be32(const std::uint8_t* src) noexcept {
    return (static_cast<std::uint32_t>(src[0]) << 24U) |
           (static_cast<std::uint32_t>(src[1]) << 16U) |
           (static_cast<std::uint32_t>(src[2]) << 8U) |
           static_cast<std::uint32_t>(src[3]);
}

constexpr std::uint64_t read_be64(const std::uint8_t* src) noexcept {
    return (static_cast<std::uint64_t>(src[0]) << 56U) |
           (static_cast<std::uint64_t>(src[1]) << 48U) |
           (static_cast<std::uint64_t>(src[2]) << 40U) |
           (static_cast<std::uint64_t>(src[3]) << 32U) |
           (static_cast<std::uint64_t>(src[4]) << 24U) |
           (static_cast<std::uint64_t>(src[5]) << 16U) |
           (static_cast<std::uint64_t>(src[6]) << 8U) |
           static_cast<std::uint64_t>(src[7]);
}

constexpr std::size_t expected_payload_size(market::MessageType type) noexcept {
    switch (type) {
        case market::MessageType::Trade:
            return kTradePayloadSize;
        case market::MessageType::Quote:
            return kQuotePayloadSize;
        case market::MessageType::Snapshot:
            return kSnapshotPayloadSize;
        case market::MessageType::Unknown:
        default:
            return 0U;
    }
}

}

std::uint32_t compute_crc32(std::span<const std::uint8_t> data) noexcept {
    std::uint32_t crc = 0xFFFFFFFFU;
    const std::uint8_t* ptr = data.data();
    std::size_t remaining = data.size();

    while (remaining >= 8U) {
        const std::uint32_t first = crc ^ read_le32(ptr);
        const std::uint32_t second = read_le32(ptr + 4);
        crc = kCrc32Tables[7][first & 0xFFU] ^
              kCrc32Tables[6][(first >> 8U) & 0xFFU] ^
              kCrc32Tables[5][(first >> 16U) & 0xFFU] ^
              kCrc32Tables[4][(first >> 24U) & 0xFFU] ^
              kCrc32Tables[3][second & 0xFFU] ^
              kCrc32Tables[2][(second >> 8U) & 0xFFU] ^
              kCrc32Tables[1][(second >> 16U) & 0xFFU] ^
              kCrc32Tables[0][(second >> 24U) & 0xFFU];
        ptr += 8;
        remaining -= 8U;
    }

    while (remaining > 0U) {
        const std::uint32_t index = (crc ^ static_cast<std::uint32_t>(*ptr)) & 0xFFU;
        crc = (crc >> 8U) ^ kCrc32Tables[0][index];
        ++ptr;
        --remaining;
    }

    return crc ^ 0xFFFFFFFFU;
}

EncodeResult encode(
    const market::MarketMessage& message,
    std::span<std::uint8_t> output) noexcept {
    if (!market::is_valid_message(message)) [[unlikely]] {
        return EncodeResult{ProtocolError::InvalidPayloadData, 0U};
    }

    const std::size_t payload_size = expected_payload_size(message.type);
    if (payload_size == 0U) [[unlikely]] {
        return EncodeResult{ProtocolError::UnknownMessageType, 0U};
    }

    const std::size_t total_size = kHeaderSize + payload_size + kChecksumSize;
    if (output.size() < total_size) [[unlikely]] {
        return EncodeResult{ProtocolError::BufferTooSmall, 0U};
    }

    std::uint8_t* ptr = output.data();
    write_be16(ptr + 0, kProtocolMagic);
    ptr[2] = kProtocolVersion;
    ptr[3] = static_cast<std::uint8_t>(message.type);
    ptr[4] = message.flags;
    ptr[5] = static_cast<std::uint8_t>(payload_size);
    write_be16(ptr + 6, message.reserved);
    write_be32(ptr + 8, message.instrument_id);
    write_be64(ptr + 12, message.sequence_number);
    write_be64(ptr + 20, message.exchange_timestamp_ns);
    write_be64(ptr + 28, message.ingest_timestamp_ns);

    std::uint8_t* payload_ptr = ptr + kHeaderSize;
    switch (message.type) {
        case market::MessageType::Trade:
            write_be64(payload_ptr + 0, static_cast<std::uint64_t>(message.payload.trade.price));
            write_be64(payload_ptr + 8, message.payload.trade.quantity);
            write_be64(payload_ptr + 16, message.payload.trade.trade_id);
            payload_ptr[24] = static_cast<std::uint8_t>(message.payload.trade.aggressor_side);
            break;
        case market::MessageType::Quote:
            write_be64(payload_ptr + 0, static_cast<std::uint64_t>(message.payload.quote.bid_price));
            write_be64(payload_ptr + 8, static_cast<std::uint64_t>(message.payload.quote.ask_price));
            write_be64(payload_ptr + 16, message.payload.quote.bid_quantity);
            write_be64(payload_ptr + 24, message.payload.quote.ask_quantity);
            break;
        case market::MessageType::Snapshot:
            write_be64(payload_ptr + 0, static_cast<std::uint64_t>(message.payload.snapshot.bid_price));
            write_be64(payload_ptr + 8, static_cast<std::uint64_t>(message.payload.snapshot.ask_price));
            write_be64(
                payload_ptr + 16,
                static_cast<std::uint64_t>(message.payload.snapshot.last_trade_price));
            write_be32(payload_ptr + 24, message.payload.snapshot.bid_quantity);
            write_be32(payload_ptr + 28, message.payload.snapshot.ask_quantity);
            break;
        case market::MessageType::Unknown:
        default:
            return EncodeResult{ProtocolError::UnknownMessageType, 0U};
    }

    const std::size_t checksum_offset = kHeaderSize + payload_size;
    const std::uint32_t checksum = compute_crc32(output.subspan(0U, checksum_offset));
    write_be32(ptr + checksum_offset, checksum);

    return EncodeResult{ProtocolError::None, total_size};
}

EncodeResult encode_frame(
    const market::MarketMessage& message,
    EncodedFrame& frame) noexcept {
    const EncodeResult res = encode(message, std::span<std::uint8_t>(frame.bytes));
    frame.length = res.ok() ? static_cast<std::uint16_t>(res.bytes_written) : 0U;
    return res;
}

DecodeResult decode(std::span<const std::uint8_t> input) noexcept {
    if (input.size() < kHeaderSize + kChecksumSize) [[unlikely]] {
        return DecodeResult{ProtocolError::BufferTooSmall, 0U, {}};
    }

    const std::uint8_t* ptr = input.data();
    if (read_be16(ptr + 0) != kProtocolMagic) [[unlikely]] {
        return DecodeResult{ProtocolError::InvalidMagic, 0U, {}};
    }

    if (ptr[2] != kProtocolVersion) [[unlikely]] {
        return DecodeResult{ProtocolError::UnsupportedVersion, 0U, {}};
    }

    const auto type = static_cast<market::MessageType>(ptr[3]);
    const std::size_t expected_size = expected_payload_size(type);
    if (expected_size == 0U) [[unlikely]] {
        return DecodeResult{ProtocolError::UnknownMessageType, 0U, {}};
    }

    const std::size_t declared_payload_size = static_cast<std::size_t>(ptr[5]);
    if (declared_payload_size != expected_size) [[unlikely]] {
        return DecodeResult{ProtocolError::InvalidPayloadLength, 0U, {}};
    }

    const std::size_t total_size = kHeaderSize + declared_payload_size + kChecksumSize;
    if (input.size() < total_size) [[unlikely]] {
        return DecodeResult{ProtocolError::BufferTooSmall, 0U, {}};
    }

    const std::size_t checksum_offset = kHeaderSize + declared_payload_size;
    const std::uint32_t expected_crc = read_be32(ptr + checksum_offset);
    const std::uint32_t actual_crc = compute_crc32(input.subspan(0U, checksum_offset));
    if (actual_crc != expected_crc) [[unlikely]] {
        return DecodeResult{ProtocolError::ChecksumMismatch, 0U, {}};
    }

    market::MarketMessage msg{};
    msg.type = type;
    msg.flags = ptr[4];
    msg.reserved = read_be16(ptr + 6);
    msg.instrument_id = read_be32(ptr + 8);
    msg.sequence_number = read_be64(ptr + 12);
    msg.exchange_timestamp_ns = read_be64(ptr + 20);
    msg.ingest_timestamp_ns = read_be64(ptr + 28);

    const std::uint8_t* payload_ptr = ptr + kHeaderSize;
    switch (type) {
        case market::MessageType::Trade: {
            const std::uint8_t raw_side = payload_ptr[24];
            if (raw_side > static_cast<std::uint8_t>(market::Side::Sell)) [[unlikely]] {
                return DecodeResult{ProtocolError::InvalidPayloadData, 0U, {}};
            }
            msg.payload.trade = market::TradePayload{
                static_cast<market::Price>(read_be64(payload_ptr + 0)),
                read_be64(payload_ptr + 8),
                read_be64(payload_ptr + 16),
                static_cast<market::Side>(raw_side),
                {}};
            break;
        }
        case market::MessageType::Quote:
            msg.payload.quote = market::QuotePayload{
                static_cast<market::Price>(read_be64(payload_ptr + 0)),
                static_cast<market::Price>(read_be64(payload_ptr + 8)),
                read_be64(payload_ptr + 16),
                read_be64(payload_ptr + 24)};
            break;
        case market::MessageType::Snapshot:
            msg.payload.snapshot = market::SnapshotPayload{
                static_cast<market::Price>(read_be64(payload_ptr + 0)),
                static_cast<market::Price>(read_be64(payload_ptr + 8)),
                static_cast<market::Price>(read_be64(payload_ptr + 16)),
                read_be32(payload_ptr + 24),
                read_be32(payload_ptr + 28)};
            break;
        case market::MessageType::Unknown:
        default:
            return DecodeResult{ProtocolError::UnknownMessageType, 0U, {}};
    }

    if (!market::is_valid_message(msg)) [[unlikely]] {
        return DecodeResult{ProtocolError::InvalidPayloadData, 0U, {}};
    }

    return DecodeResult{ProtocolError::None, total_size, msg};
}

DecodeResult decode_frame(const EncodedFrame& frame) noexcept {
    if (frame.length > frame.bytes.size()) [[unlikely]] {
        return DecodeResult{ProtocolError::InvalidPayloadLength, 0U, {}};
    }
    return decode(frame.view());
}

}