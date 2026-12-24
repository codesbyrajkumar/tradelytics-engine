#include "tradelytics/replay/market_data_replay.hpp"

#include <array>
#include <stdexcept>

namespace tradelytics::replay {

namespace {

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

}

MarketDataRecorder::MarketDataRecorder(const std::filesystem::path& file_path)
    : stream_(file_path, std::ios::binary | std::ios::trunc) {
    if (!stream_.is_open()) {
        throw std::runtime_error("Failed to open recording file for writing");
    }

    std::array<std::uint8_t, kRecordingHeaderSize> header{};
    write_be32(header.data() + 0, kRecordingMagic);
    write_be16(header.data() + 4, kRecordingVersion);
    write_be16(header.data() + 6, 0U);

    stream_.write(
        reinterpret_cast<const char*>(header.data()),
        static_cast<std::streamsize>(header.size()));
    if (!stream_.good()) {
        throw std::runtime_error("Failed to write recording file header");
    }
    bytes_written_ = header.size();
}

MarketDataRecorder::~MarketDataRecorder() noexcept {
    close();
}

bool MarketDataRecorder::write_message(const market::MarketMessage& message) {
    protocol::EncodedFrame frame{};
    const protocol::EncodeResult enc = protocol::encode_frame(message, frame);
    if (!enc.ok()) {
        return false;
    }
    return write_frame(frame);
}

bool MarketDataRecorder::write_frame(const protocol::EncodedFrame& frame) {
    if (!stream_.is_open() ||
        frame.length < protocol::kMinFrameSize ||
        frame.length > protocol::kMaxFrameSize) {
        return false;
    }

    std::array<std::uint8_t, 2> len_buf{};
    write_be16(len_buf.data(), frame.length);

    stream_.write(
        reinterpret_cast<const char*>(len_buf.data()),
        static_cast<std::streamsize>(len_buf.size()));
    stream_.write(
        reinterpret_cast<const char*>(frame.bytes.data()),
        static_cast<std::streamsize>(frame.length));

    if (!stream_.good()) {
        return false;
    }

    ++records_written_;
    bytes_written_ += len_buf.size() + frame.length;
    return true;
}

void MarketDataRecorder::flush() {
    if (stream_.is_open()) {
        stream_.flush();
    }
}

void MarketDataRecorder::close() noexcept {
    if (stream_.is_open()) {
        stream_.flush();
        stream_.close();
    }
}

bool MarketDataRecorder::is_open() const noexcept {
    return stream_.is_open();
}

std::uint64_t MarketDataRecorder::records_written() const noexcept {
    return records_written_;
}

std::uint64_t MarketDataRecorder::bytes_written() const noexcept {
    return bytes_written_;
}

MarketDataReplayer::MarketDataReplayer(const std::filesystem::path& file_path)
    : stream_(file_path, std::ios::binary) {
    if (!stream_.is_open()) {
        throw std::runtime_error("Failed to open recording file for replay");
    }

    std::array<std::uint8_t, kRecordingHeaderSize> header{};
    stream_.read(
        reinterpret_cast<char*>(header.data()),
        static_cast<std::streamsize>(header.size()));
    if (stream_.gcount() != static_cast<std::streamsize>(header.size())) {
        throw std::runtime_error("Recording file is truncated or missing header");
    }

    if (read_be32(header.data() + 0) != kRecordingMagic) {
        throw std::runtime_error("Invalid recording file magic");
    }

    if (read_be16(header.data() + 4) != kRecordingVersion) {
        throw std::runtime_error("Unsupported recording file version");
    }
}

void MarketDataReplayer::rewind() {
    stream_.clear();
    stream_.seekg(static_cast<std::streamoff>(kRecordingHeaderSize), std::ios::beg);
    if (!stream_.good()) {
        throw std::runtime_error("Failed to rewind recording file");
    }
}

bool MarketDataReplayer::read_next_frame(
    protocol::EncodedFrame& out_frame,
    bool& eof,
    bool& truncated) {
    eof = false;
    truncated = false;

    std::array<std::uint8_t, 2> len_buf{};
    stream_.read(
        reinterpret_cast<char*>(len_buf.data()),
        static_cast<std::streamsize>(len_buf.size()));

    const std::streamsize len_read = stream_.gcount();
    if (len_read == 0) {
        eof = true;
        return false;
    }
    if (len_read != static_cast<std::streamsize>(len_buf.size())) {
        truncated = true;
        return false;
    }

    const std::uint16_t frame_len = read_be16(len_buf.data());
    if (frame_len == 0U || frame_len > protocol::kMaxFrameSize) {
        truncated = true;
        return false;
    }

    stream_.read(
        reinterpret_cast<char*>(out_frame.bytes.data()),
        static_cast<std::streamsize>(frame_len));
    if (stream_.gcount() != static_cast<std::streamsize>(frame_len)) {
        truncated = true;
        return false;
    }

    out_frame.length = frame_len;
    return true;
}

}