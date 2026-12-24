#pragma once

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "tradelytics/concurrency/backpressure.hpp"

namespace tradelytics::concurrency {

template <typename T>
class MutexRingBuffer {
public:
    static_assert(std::is_default_constructible_v<T>,
                  "MutexRingBuffer element type must be default constructible");

    explicit MutexRingBuffer(std::size_t capacity)
        : capacity_(validate_capacity(capacity)),
          mask_(capacity_ - 1U),
          buffer_(capacity_) {}

    MutexRingBuffer(const MutexRingBuffer&) = delete;
    MutexRingBuffer& operator=(const MutexRingBuffer&) = delete;
    MutexRingBuffer(MutexRingBuffer&&) = delete;
    MutexRingBuffer& operator=(MutexRingBuffer&&) = delete;

    [[nodiscard]] bool try_push(const T& item) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (tail_ - head_ == capacity_) {
            return false;
        }
        buffer_[tail_ & mask_] = item;
        ++tail_;
        return true;
    }

    [[nodiscard]] bool try_push(T&& item) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (tail_ - head_ == capacity_) {
            return false;
        }
        buffer_[tail_ & mask_] = std::move(item);
        ++tail_;
        return true;
    }

    [[nodiscard]] PushResult push_with_policy(
        const T& item,
        BackpressurePolicy policy,
        const std::atomic<bool>& stop_flag) {
        if (try_push(item)) {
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

    [[nodiscard]] bool try_pop(T& out) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (tail_ == head_) {
            return false;
        }
        out = std::move(buffer_[head_ & mask_]);
        ++head_;
        return true;
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return capacity_;
    }

    [[nodiscard]] std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return tail_ - head_;
    }

    [[nodiscard]] bool empty() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return tail_ == head_;
    }

    [[nodiscard]] bool full() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return (tail_ - head_) == capacity_;
    }

    [[nodiscard]] static constexpr bool is_lock_free() noexcept {
        return false;
    }

private:
    [[nodiscard]] static std::size_t validate_capacity(std::size_t capacity) {
        if (capacity < 2U || !std::has_single_bit(capacity)) {
            throw std::invalid_argument(
                "MutexRingBuffer capacity must be a power of two and at least 2");
        }
        return capacity;
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<T> buffer_;
    mutable std::mutex mutex_{};
    std::size_t head_{0U};
    std::size_t tail_{0U};
};

}