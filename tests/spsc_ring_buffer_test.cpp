#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>

#include <gtest/gtest.h>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/core/version.hpp"
#include "tradelytics/market/messages.hpp"

namespace {

using tradelytics::concurrency::BackpressurePolicy;
using tradelytics::concurrency::PushResult;
using tradelytics::concurrency::SpscRingBuffer;
using tradelytics::market::MarketMessage;
using tradelytics::market::MessageType;
using tradelytics::market::Side;
using tradelytics::market::make_trade;
using tradelytics::market::to_fixed_price;

TEST(SpscRingBufferTest, InitialStateAndMetadata) {
    EXPECT_TRUE(SpscRingBuffer<MarketMessage>::is_lock_free());
    EXPECT_GE(alignof(SpscRingBuffer<MarketMessage>), tradelytics::core::kCacheLineSize);

    SpscRingBuffer<MarketMessage> queue(16U);
    EXPECT_EQ(queue.capacity(), 16U);
    EXPECT_EQ(queue.size(), 0U);
    EXPECT_TRUE(queue.empty());
    EXPECT_FALSE(queue.full());
}

TEST(SpscRingBufferTest, RejectsInvalidCapacities) {
    EXPECT_THROW((SpscRingBuffer<std::uint64_t>(0U)), std::invalid_argument);
    EXPECT_THROW((SpscRingBuffer<std::uint64_t>(1U)), std::invalid_argument);
    EXPECT_THROW((SpscRingBuffer<std::uint64_t>(3U)), std::invalid_argument);
    EXPECT_THROW((SpscRingBuffer<std::uint64_t>(6U)), std::invalid_argument);
    EXPECT_THROW((SpscRingBuffer<std::uint64_t>(100U)), std::invalid_argument);
    EXPECT_NO_THROW((SpscRingBuffer<std::uint64_t>(2U)));
    EXPECT_NO_THROW((SpscRingBuffer<std::uint64_t>(1024U)));
}

TEST(SpscRingBufferTest, EmptyQueuePopReturnsFalseAndLeavesOutputUnchanged) {
    SpscRingBuffer<std::uint64_t> queue(8U);
    std::uint64_t value = 9999U;
    EXPECT_FALSE(queue.try_pop(value));
    EXPECT_EQ(value, 9999U);
    EXPECT_TRUE(queue.empty());
}

TEST(SpscRingBufferTest, FullQueueRejectsAdditionalPushes) {
    SpscRingBuffer<std::uint64_t> queue(4U);

    for (std::uint64_t i = 0U; i < 4U; ++i) {
        EXPECT_TRUE(queue.try_push(i));
    }

    EXPECT_TRUE(queue.full());
    EXPECT_FALSE(queue.empty());
    EXPECT_EQ(queue.size(), 4U);
    EXPECT_FALSE(queue.try_push(42U));
    EXPECT_EQ(queue.size(), 4U);
}

TEST(SpscRingBufferTest, MaintainsStrictFifoOrdering) {
    SpscRingBuffer<std::uint64_t> queue(16U);

    for (std::uint64_t i = 1U; i <= 16U; ++i) {
        ASSERT_TRUE(queue.try_push(i * 10U));
    }

    for (std::uint64_t i = 1U; i <= 16U; ++i) {
        std::uint64_t out = 0U;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, i * 10U);
    }

    EXPECT_TRUE(queue.empty());
}

TEST(SpscRingBufferTest, HandlesRepeatedWraparoundCorrectly) {
    SpscRingBuffer<std::uint64_t> queue(4U);

    for (std::uint64_t cycle = 0U; cycle < 5000U; ++cycle) {
        const std::uint64_t base = cycle * 3U;
        ASSERT_TRUE(queue.try_push(base));
        ASSERT_TRUE(queue.try_push(base + 1U));
        ASSERT_TRUE(queue.try_push(base + 2U));

        std::uint64_t out = 0U;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, base);
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, base + 1U);
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, base + 2U);
    }

    EXPECT_TRUE(queue.empty());
}

TEST(SpscRingBufferTest, SupportsMoveOnlyTypes) {
    SpscRingBuffer<std::unique_ptr<int>> queue(4U);
    auto ptr = std::make_unique<int>(2026);
    ASSERT_TRUE(queue.try_push(std::move(ptr)));
    EXPECT_EQ(ptr, nullptr);

    std::unique_ptr<int> out;
    ASSERT_TRUE(queue.try_pop(out));
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(*out, 2026);
}

TEST(SpscRingBufferTest, BackpressureDropNewestReturnsImmediatelyWhenFull) {
    SpscRingBuffer<std::uint64_t> queue(2U);
    ASSERT_TRUE(queue.try_push(1U));
    ASSERT_TRUE(queue.try_push(2U));

    std::atomic<bool> stop_flag{false};
    const PushResult res = queue.push_with_policy(3U, BackpressurePolicy::DropNewest, stop_flag);
    EXPECT_FALSE(res.pushed);
    EXPECT_EQ(res.retries, 0U);
}

TEST(SpscRingBufferTest, BackpressureSpinWaitSucceedsWhenConsumerDrains) {
    SpscRingBuffer<std::uint64_t> queue(2U);
    ASSERT_TRUE(queue.try_push(1U));
    ASSERT_TRUE(queue.try_push(2U));

    std::atomic<bool> stop_flag{false};
    std::thread consumer([&queue]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        std::uint64_t popped = 0U;
        EXPECT_TRUE(queue.try_pop(popped));
        EXPECT_EQ(popped, 1U);
    });

    const PushResult res = queue.push_with_policy(3U, BackpressurePolicy::SpinWait, stop_flag);
    consumer.join();

    EXPECT_TRUE(res.pushed);
    EXPECT_GT(res.retries, 0U);

    std::uint64_t out = 0U;
    ASSERT_TRUE(queue.try_pop(out));
    EXPECT_EQ(out, 2U);
    ASSERT_TRUE(queue.try_pop(out));
    EXPECT_EQ(out, 3U);
}

TEST(SpscRingBufferTest, BackpressureYieldWaitStopsWhenStopFlagSet) {
    SpscRingBuffer<std::uint64_t> queue(2U);
    ASSERT_TRUE(queue.try_push(1U));
    ASSERT_TRUE(queue.try_push(2U));

    std::atomic<bool> stop_flag{false};
    std::thread stopper([&stop_flag]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        stop_flag.store(true, std::memory_order_release);
    });

    const PushResult res = queue.push_with_policy(3U, BackpressurePolicy::YieldWait, stop_flag);
    stopper.join();

    EXPECT_FALSE(res.pushed);
    EXPECT_GT(res.retries, 0U);
}

TEST(SpscRingBufferTest, ConcurrentProducerConsumerPreservesOrderAndIntegrity) {
    constexpr std::uint64_t kMessageCount = 500000U;
    SpscRingBuffer<MarketMessage> queue(1024U);
    std::atomic<bool> stop_flag{false};
    std::uint64_t mismatches = 0U;
    std::uint64_t received = 0U;

    std::thread producer([&]() {
        for (std::uint64_t seq = 1U; seq <= kMessageCount; ++seq) {
            const MarketMessage msg = make_trade(
                seq,
                seq * 10U,
                seq * 10U + 1U,
                static_cast<std::uint32_t>((seq % 8U) + 1U),
                to_fixed_price(100.0) + static_cast<std::int64_t>(seq % 1000U),
                (seq % 500U) + 1U,
                seq,
                (seq % 2U == 0U) ? Side::Buy : Side::Sell);

            const PushResult res =
                queue.push_with_policy(msg, BackpressurePolicy::SpinWait, stop_flag);
            if (!res.pushed) {
                break;
            }
        }
    });

    std::thread consumer([&]() {
        MarketMessage msg{};
        for (std::uint64_t expected = 1U; expected <= kMessageCount; ++expected) {
            while (!queue.try_pop(msg)) {
                tradelytics::concurrency::cpu_relax();
            }
            ++received;
            if (msg.sequence_number != expected ||
                msg.type != MessageType::Trade ||
                msg.payload.trade.trade_id != expected ||
                msg.instrument_id != static_cast<std::uint32_t>((expected % 8U) + 1U)) {
                ++mismatches;
            }
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(received, kMessageCount);
    EXPECT_EQ(mismatches, 0U);
    EXPECT_TRUE(queue.empty());
}

TEST(SpscRingBufferTest, ConcurrentSmallCapacityHighWraparoundIntegrity) {
    constexpr std::uint64_t kMessageCount = 200000U;
    SpscRingBuffer<std::uint64_t> queue(8U);
    std::atomic<bool> stop_flag{false};
    std::uint64_t mismatches = 0U;

    std::thread producer([&]() {
        for (std::uint64_t i = 1U; i <= kMessageCount; ++i) {
            const PushResult res =
                queue.push_with_policy(i, BackpressurePolicy::YieldWait, stop_flag);
            if (!res.pushed) {
                break;
            }
        }
    });

    std::thread consumer([&]() {
        std::uint64_t value = 0U;
        for (std::uint64_t expected = 1U; expected <= kMessageCount; ++expected) {
            while (!queue.try_pop(value)) {
                std::this_thread::yield();
            }
            if (value != expected) {
                ++mismatches;
            }
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(mismatches, 0U);
    EXPECT_TRUE(queue.empty());
}

}