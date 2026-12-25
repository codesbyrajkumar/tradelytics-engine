#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <utility>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/core/clock.hpp"
#include "tradelytics/core/thread_utils.hpp"
#include "tradelytics/core/version.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/market/synthetic_generator.hpp"
#include "tradelytics/pipeline/sequence_tracker.hpp"
#include "tradelytics/protocol/binary_protocol.hpp"

namespace tradelytics::pipeline {

enum class ConsumerWaitStrategy : std::uint8_t {
    BusySpin = 0,
    Yield = 1
};

struct PipelineConfig {
    std::size_t queue_capacity{65536U};
    concurrency::BackpressurePolicy backpressure_policy{
        concurrency::BackpressurePolicy::SpinWait};
    ConsumerWaitStrategy consumer_wait_strategy{ConsumerWaitStrategy::BusySpin};
    int producer_cpu_core{-1};
    int consumer_cpu_core{-1};
    bool track_queue_depth{true};
    bool enable_timestamps{true};
};

struct PipelineStats {
    std::uint64_t messages_generated{0U};
    std::uint64_t messages_encoded{0U};
    std::uint64_t encode_errors{0U};
    std::uint64_t messages_pushed{0U};
    std::uint64_t messages_dropped{0U};
    std::uint64_t producer_retries{0U};
    std::uint64_t messages_popped{0U};
    std::uint64_t messages_decoded{0U};
    std::uint64_t decode_errors{0U};
    std::uint64_t sequence_gaps{0U};
    std::uint64_t missing_messages{0U};
    std::uint64_t duplicate_messages{0U};
    std::uint64_t out_of_order_messages{0U};
    std::size_t peak_queue_depth{0U};
    core::TimestampNs elapsed_ns{0U};
    bool producer_affinity_applied{false};
    bool consumer_affinity_applied{false};
};

template <template <typename> class QueueTemplate>
class MarketDataPipeline {
public:
    using QueueType = QueueTemplate<protocol::EncodedFrame>;

    explicit MarketDataPipeline(const PipelineConfig& config = {})
        : config_(config),
          queue_(config.queue_capacity) {}

    MarketDataPipeline(const MarketDataPipeline&) = delete;
    MarketDataPipeline& operator=(const MarketDataPipeline&) = delete;
    MarketDataPipeline(MarketDataPipeline&&) = delete;
    MarketDataPipeline& operator=(MarketDataPipeline&&) = delete;

    void request_stop() noexcept {
        stop_requested_.store(true, std::memory_order_release);
    }

    [[nodiscard]] bool stop_requested() const noexcept {
        return stop_requested_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::uint64_t live_pushed_count() const noexcept {
        return producer_counters_.pushed.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t live_popped_count() const noexcept {
        return consumer_counters_.popped.load(std::memory_order_relaxed);
    }

    [[nodiscard]] PipelineStats run(market::SyntheticFeedGenerator& generator) {
        return run(generator, [](const market::MarketMessage&, core::TimestampNs) noexcept {});
    }

    template <typename MessageHandler>
    [[nodiscard]] PipelineStats run(
        market::SyntheticFeedGenerator& generator,
        MessageHandler&& handler) {
        stop_requested_.store(false, std::memory_order_release);
        producer_done_.store(false, std::memory_order_release);
        producer_counters_.reset();
        consumer_counters_.reset();

        PipelineStats stats{};
        bool producer_affinity_ok = false;
        bool consumer_affinity_ok = false;
        std::size_t peak_depth = 0U;
        SequenceTracker tracker{1U};
        const bool need_producer_clock =
            config_.enable_timestamps || (generator.config().target_rate_per_sec > 0U);

        const core::TimestampNs start_ns = core::monotonic_now_ns();

        std::thread consumer_thread([&]() {
            if (config_.consumer_cpu_core >= 0) {
                consumer_affinity_ok =
                    core::set_current_thread_affinity(config_.consumer_cpu_core);
            }

            protocol::EncodedFrame frame{};
            std::uint64_t popped = 0U;
            std::uint64_t decoded = 0U;
            std::uint64_t decode_errs = 0U;

            auto process_frame = [&]() {
                const core::TimestampNs dequeued_ns =
                    config_.enable_timestamps ? core::monotonic_now_ns() : 0U;
                ++popped;

                const protocol::DecodeResult res = protocol::decode_frame(frame);
                if (!res.ok()) [[unlikely]] {
                    ++decode_errs;
                    return;
                }

                ++decoded;
                if ((decoded & 63U) == 0U) [[unlikely]] {
                    consumer_counters_.popped.store(popped, std::memory_order_relaxed);
                    consumer_counters_.decoded.store(decoded, std::memory_order_relaxed);
                }
                (void)tracker.on_sequence(res.message.sequence_number);
                handler(res.message, dequeued_ns);
            };

            while (true) {
                if (queue_.try_pop(frame)) [[likely]] {
                    process_frame();
                    continue;
                }

                if (producer_done_.load(std::memory_order_acquire)) [[unlikely]] {
                    while (queue_.try_pop(frame)) {
                        process_frame();
                    }
                    break;
                }

                if (config_.consumer_wait_strategy == ConsumerWaitStrategy::BusySpin) {
                    concurrency::cpu_relax();
                } else {
                    std::this_thread::yield();
                }
            }

            consumer_counters_.popped.store(popped, std::memory_order_relaxed);
            consumer_counters_.decoded.store(decoded, std::memory_order_relaxed);
            consumer_counters_.decode_errors.store(decode_errs, std::memory_order_relaxed);
        });

        std::thread producer_thread([&]() {
            if (config_.producer_cpu_core >= 0) {
                producer_affinity_ok =
                    core::set_current_thread_affinity(config_.producer_cpu_core);
            }

            protocol::EncodedFrame frame{};
            std::uint64_t generated = 0U;
            std::uint64_t encoded = 0U;
            std::uint64_t encode_errs = 0U;
            std::uint64_t pushed = 0U;
            std::uint64_t dropped = 0U;
            std::uint64_t retries = 0U;

            while (!stop_requested_.load(std::memory_order_acquire) && generator.has_next()) {
                const core::TimestampNs now_ns =
                    need_producer_clock ? core::monotonic_now_ns() : 0U;
                const market::MarketMessage msg = generator.next(now_ns);
                ++generated;

                const protocol::EncodeResult enc = protocol::encode_frame(msg, frame);
                if (!enc.ok()) [[unlikely]] {
                    ++encode_errs;
                    continue;
                }
                ++encoded;

                const concurrency::PushResult push_res = queue_.push_with_policy(
                    frame, config_.backpressure_policy, stop_requested_);
                retries += push_res.retries;

                if (push_res.pushed) [[likely]] {
                    ++pushed;
                    if ((pushed & 63U) == 0U) [[unlikely]] {
                        producer_counters_.pushed.store(pushed, std::memory_order_relaxed);
                    }
                    if (config_.track_queue_depth) {
                        const std::size_t depth = queue_.size();
                        if (depth > peak_depth) {
                            peak_depth = depth;
                        }
                    }
                } else {
                    ++dropped;
                    producer_counters_.dropped.store(dropped, std::memory_order_relaxed);
                }

                const std::uint64_t delay_ns = generator.inter_message_delay_ns();
                if (delay_ns > 0U) [[unlikely]] {
                    const core::TimestampNs target_ns = now_ns + delay_ns;
                    while (!stop_requested_.load(std::memory_order_acquire) &&
                           core::monotonic_now_ns() < target_ns) {
                        concurrency::cpu_relax();
                    }
                }
            }

            producer_counters_.generated.store(generated, std::memory_order_relaxed);
            producer_counters_.encoded.store(encoded, std::memory_order_relaxed);
            producer_counters_.encode_errors.store(encode_errs, std::memory_order_relaxed);
            producer_counters_.pushed.store(pushed, std::memory_order_relaxed);
            producer_counters_.dropped.store(dropped, std::memory_order_relaxed);
            producer_counters_.retries.store(retries, std::memory_order_relaxed);
            producer_done_.store(true, std::memory_order_release);
        });

        producer_thread.join();
        consumer_thread.join();

        const core::TimestampNs end_ns = core::monotonic_now_ns();

        stats.messages_generated = producer_counters_.generated.load(std::memory_order_relaxed);
        stats.messages_encoded = producer_counters_.encoded.load(std::memory_order_relaxed);
        stats.encode_errors = producer_counters_.encode_errors.load(std::memory_order_relaxed);
        stats.messages_pushed = producer_counters_.pushed.load(std::memory_order_relaxed);
        stats.messages_dropped = producer_counters_.dropped.load(std::memory_order_relaxed);
        stats.producer_retries = producer_counters_.retries.load(std::memory_order_relaxed);
        stats.messages_popped = consumer_counters_.popped.load(std::memory_order_relaxed);
        stats.messages_decoded = consumer_counters_.decoded.load(std::memory_order_relaxed);
        stats.decode_errors = consumer_counters_.decode_errors.load(std::memory_order_relaxed);
        stats.sequence_gaps = tracker.gap_events();
        stats.missing_messages = tracker.missing_messages();
        stats.duplicate_messages = tracker.duplicate_messages();
        stats.out_of_order_messages = tracker.out_of_order_messages();
        stats.peak_queue_depth = peak_depth;
        stats.elapsed_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0U;
        stats.producer_affinity_applied = producer_affinity_ok;
        stats.consumer_affinity_applied = consumer_affinity_ok;

        return stats;
    }

private:
    struct alignas(core::kCacheLineSize) ProducerCounters {
        std::atomic<std::uint64_t> generated{0U};
        std::atomic<std::uint64_t> encoded{0U};
        std::atomic<std::uint64_t> encode_errors{0U};
        std::atomic<std::uint64_t> pushed{0U};
        std::atomic<std::uint64_t> dropped{0U};
        std::atomic<std::uint64_t> retries{0U};

        void reset() noexcept {
            generated.store(0U, std::memory_order_relaxed);
            encoded.store(0U, std::memory_order_relaxed);
            encode_errors.store(0U, std::memory_order_relaxed);
            pushed.store(0U, std::memory_order_relaxed);
            dropped.store(0U, std::memory_order_relaxed);
            retries.store(0U, std::memory_order_relaxed);
        }
    };

    struct alignas(core::kCacheLineSize) ConsumerCounters {
        std::atomic<std::uint64_t> popped{0U};
        std::atomic<std::uint64_t> decoded{0U};
        std::atomic<std::uint64_t> decode_errors{0U};

        void reset() noexcept {
            popped.store(0U, std::memory_order_relaxed);
            decoded.store(0U, std::memory_order_relaxed);
            decode_errors.store(0U, std::memory_order_relaxed);
        }
    };

    PipelineConfig config_;
    QueueType queue_;
    alignas(core::kCacheLineSize) std::atomic<bool> stop_requested_{false};
    alignas(core::kCacheLineSize) std::atomic<bool> producer_done_{false};
    ProducerCounters producer_counters_{};
    ConsumerCounters consumer_counters_{};
};

}