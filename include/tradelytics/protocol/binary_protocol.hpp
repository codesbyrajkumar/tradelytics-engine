#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <type_traits>

#include "tradelytics/core/version.hpp"
#include "tradelytics/market/messages.hpp"

namespace tradelytics::protocol {

inline constexpr std::uint16_t kProtocolMagic = 0x544CU;
inline constexpr std::uint8_t kProtocolVersion = 1U;

inline constexpr std::size_t kHeaderSize = 36U;
inline constexpr std::size_t kChecksumSize = 4U;
inline constexpr std::size_t kTradePayloadSize = 25U;
inline constexpr std::size_t kQuotePayloadSize = 32U;
inline constexpr std::size_t kSnapshotPayloadSize = 32U;
inline constexpr std::size_t kMaxPayloadSize = 32U;
inline constexpr std::size_t kMinFrameSize = kHeaderSize + kTradePayloadSize + kChecksumSize;
inline constexpr std::size_t kMaxFrameSize = kHeaderSize + kMaxPayloadSize + kChecksumSize;

enum class ProtocolError : std::uint8_t {
    None = 0,
    BufferTooSmall = 1,
    InvalidMagic = 2,
    UnsupportedVersion = 3,
    UnknownMessageType = 4,
    InvalidPayloadLength = 5,
    ChecksumMismatch = 6,
    InvalidPayloadData = 7
};

struct EncodeResult {
    ProtocolError error{ProtocolError::None};
    std::size_t bytes_written{0U};

    [[nodiscard]] constexpr bool ok() const noexcept {
        return error == ProtocolError::None;
    }
};

struct DecodeResult {
    ProtocolError error{ProtocolError::None};
    std::size_t bytes_consumed{0U};
    market::MarketMessage message{};

    [[nodiscard]] constexpr bool ok() const noexcept {
        return error == ProtocolError::None;
    }
};

struct alignas(core::kCacheLineSize) EncodedFrame {
    std::array<std::uint8_t, kMaxFrameSize> bytes{};
    std::uint16_t length{0U};
    std::uint16_t reserved{0U};
    std::uint32_t padding{0U};

    [[nodiscard]] std::span<const std::uint8_t> view() const noexcept {
        return std::span<const std::uint8_t>(bytes.data(), length);
    }
};

static_assert(std::is_trivially_copyable_v<EncodedFrame>);
static_assert(std::is_standard_layout_v<EncodedFrame>);
static_assert(alignof(EncodedFrame) == core::kCacheLineSize);

[[nodiscard]] constexpr std::string_view to_string(ProtocolError error) noexcept {
    switch (error) {
        case ProtocolError::None:
            return "None";
        case ProtocolError::BufferTooSmall:
            return "BufferTooSmall";
        case ProtocolError::InvalidMagic:
            return "InvalidMagic";
        case ProtocolError::UnsupportedVersion:
            return "UnsupportedVersion";
        case ProtocolError::UnknownMessageType:
            return "UnknownMessageType";
        case ProtocolError::InvalidPayloadLength:
            return "InvalidPayloadLength";
        case ProtocolError::ChecksumMismatch:
            return "ChecksumMismatch";
        case ProtocolError::InvalidPayloadData:
            return "InvalidPayloadData";
        default:
            return "UnknownError";
    }
}

[[nodiscard]] std::uint32_t compute_crc32(std::span<const std::uint8_t> data) noexcept;

[[nodiscard]] EncodeResult encode(
    const market::MarketMessage& message,
    std::span<std::uint8_t> output) noexcept;

[[nodiscard]] EncodeResult encode_frame(
    const market::MarketMessage& message,
    EncodedFrame& frame) noexcept;

[[nodiscard]] DecodeResult decode(std::span<const std::uint8_t> input) noexcept;

[[nodiscard]] DecodeResult decode_frame(const EncodedFrame& frame) noexcept;

}