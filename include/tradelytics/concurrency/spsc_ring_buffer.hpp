#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/core/version.hpp"

namespace tradelytics::concurrency {

template <typename T>
class SpscRingBuffer {
public:
    static_assert(std::atomic<std::size_t>::is_always_lock_free,
                  "std::atomic<std::size_t> must be lock-free on this platform");
    static_assert(std::is_default_constructible_v<T>,
                  "SpscRingBuffer element type must be default constructible");

    explicit SpscRingBuffer(std::size_t capacity)
        : capacity_(validate_capacity(capacity)),
          mask_(capacity_ - 1U),
          buffer_(capacity_) {}

    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
    SpscRingBuffer(SpscRingBuffer&&) = delete;
    SpscRingBuffer& operator=(SpscRingBuffer&&) = delete;

    [[nodiscard]] bool try_push(const T& item) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        const std::size_t tail = producer_.tail.load(std::memory_order_relaxed);
        if (tail - producer_.cached_head == capacity_) [[unlikely]] {
            producer_.cached_head = consumer_.head.load(std::memory_order_acquire);
            if (tail - producer_.cached_head == capacity_) [[unlikely]] {
                return false;
            }
        }
        buffer_[tail & mask_] = item;
        producer_.tail.store(tail + 1U, std::memory_order_release);
        return true;
    }

    [[nodiscard]] bool try_push(T&& item) noexcept(std::is_nothrow_move_assignable_v<T>) {
        const std::size_t tail = producer_.tail.load(std::memory_order_relaxed);
        if (tail - producer_.cached_head == capacity_) [[unlikely]] {
            producer_.cached_head = consumer_.head.load(std::memory_order_acquire);
            if (tail - producer_.cached_head == capacity_) [[unlikely]] {
                return false;
            }
        }
        buffer_[tail & mask_] = std::move(item);
        producer_.tail.store(tail + 1U, std::memory_order_release);
        return true;
    }

    [[nodiscard]] PushResult push_with_policy(
        const T& item,
        BackpressurePolicy policy,
        const std::atomic<bool>& stop_flag) noexcept(std::is_nothrow_copy_assignable_v<T>) {
        if (try_push(item)) [[likely]] {
            return PushResult{true, 0U};
        }
        if (policy == BackpressurePolicy::DropNewest) {
            return PushResult{false, 0U};
        }

        std::uint64_t retries = 0U;
        while (!stop_flag.load(std::memory_order_acquire)) {
            ++retries;
            if (policy == BackpressurePolicy::SpinWait) {
                cpu_relax();
            } else {
                std::this_thread::yield();
            }
            if (try_push(item)) {
                return PushResult{true, retries};
            }
        }
        return PushResult{false, retries};
    }

    [[nodiscard]] bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        const std::size_t head = consumer_.head.load(std::memory_order_relaxed);
        if (consumer_.cached_tail == head) [[unlikely]] {
            consumer_.cached_tail = producer_.tail.load(std::memory_order_acquire);
            if (consumer_.cached_tail == head) [[unlikely]] {
                return false;
            }
        }
        out = std::move(buffer_[head & mask_]);
        consumer_.head.store(head + 1U, std::memory_order_release);
        return true;
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return capacity_;
    }

    [[nodiscard]] std::size_t size() const noexcept {
        const std::size_t head = consumer_.head.load(std::memory_order_acquire);
        const std::size_t tail = producer_.tail.load(std::memory_order_acquire);
        return std::min(tail - head, capacity_);
    }

    [[nodiscard]] bool empty() const noexcept {
        return consumer_.head.load(std::memory_order_acquire) ==
               producer_.tail.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool full() const noexcept {
        const std::size_t head = consumer_.head.load(std::memory_order_acquire);
        const std::size_t tail = producer_.tail.load(std::memory_order_acquire);
        return (tail - head) >= capacity_;
    }

    [[nodiscard]] static constexpr bool is_lock_free() noexcept {
        return std::atomic<std::size_t>::is_always_lock_free;
    }

private:
    struct alignas(core::kCacheLineSize) ProducerState {
        std::atomic<std::size_t> tail{0U};
        std::size_t cached_head{0U};
    };

    struct alignas(core::kCacheLineSize) ConsumerState {
        std::atomic<std::size_t> head{0U};
        std::size_t cached_tail{0U};
    };

    [[nodiscard]] static std::size_t validate_capacity(std::size_t capacity) {
        if (capacity < 2U || !std::has_single_bit(capacity)) {
            throw std::invalid_argument(
                "SpscRingBuffer capacity must be a power of two and at least 2");
        }
        return capacity;
    }

    alignas(core::kCacheLineSize) const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<T> buffer_;

    ProducerState producer_{};
    ConsumerState consumer_{};
};

}