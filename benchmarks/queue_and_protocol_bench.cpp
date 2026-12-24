#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>

#include <benchmark/benchmark.h>

#include "tradelytics/analytics/microstructure_analytics.hpp"
#include "tradelytics/concurrency/backpressure.hpp"
#include "tradelytics/concurrency/mutex_ring_buffer.hpp"
#include "tradelytics/concurrency/spsc_ring_buffer.hpp"
#include "tradelytics/market/messages.hpp"
#include "tradelytics/protocol/binary_protocol.hpp"

namespace {

using namespace tradelytics::analytics;
using namespace tradelytics::concurrency;
using namespace tradelytics::market;
using namespace tradelytics::protocol;

void BM_BinaryProtocolEncode(benchmark::State& state) {
    const MarketMessage msg = make_quote(
        1U, 1000U, 1010U, 1U, to_fixed_price(150.25), to_fixed_price(150.30), 500U, 450U);
    EncodedFrame frame{};

    for (auto _ : state) {
        EncodeResult res = encode_frame(msg, frame);
        benchmark::DoNotOptimize(res);
        benchmark::DoNotOptimize(frame.bytes);
    }
    state.SetItemsProcessed(state.iterations());
}

void BM_BinaryProtocolDecode(benchmark::State& state) {
    const MarketMessage msg = make_quote(
        1U, 1000U, 1010U, 1U, to_fixed_price(150.25), to_fixed_price(150.30), 500U, 450U);
    EncodedFrame frame{};
    (void)encode_frame(msg, frame);

    for (auto _ : state) {
        DecodeResult res = decode_frame(frame);
        benchmark::DoNotOptimize(res);
    }
    state.SetItemsProcessed(state.iterations());
}

void BM_MicrostructureOnMessage(benchmark::State& state) {
    MicrostructureEngine engine(16U);
    const MarketMessage quote = make_quote(
        1U, 1000U, 1010U, 1U, to_fixed_price(150.25), to_fixed_price(150.30), 500U, 450U);
    const MarketMessage trade = make_trade(
        2U, 1020U, 1030U, 1U, to_fixed_price(150.30), 100U, 1U, Side::Buy);

    bool toggle = false;
    for (auto _ : state) {
        engine.on_message(toggle ? trade : quote);
        toggle = !toggle;
    }
    std::uint64_t total = engine.total_messages();
    benchmark::DoNotOptimize(total);
    state.SetItemsProcessed(state.iterations());
}

template <template <typename> class QueueTemplate>
void BM_QueueThroughput(benchmark::State& state) {
    const auto capacity = static_cast<std::size_t>(state.range(0));
    constexpr std::uint64_t kBatchSize = 100000U;
    const MarketMessage sample = make_trade(
        1U, 1000U, 1005U, 1U, to_fixed_price(100.50), 25U, 1U, Side::Buy);

    for (auto _ : state) {
        QueueTemplate<MarketMessage> queue(capacity);
        std::atomic<bool> stop_flag{false};
        std::uint64_t checksum = 0U;

        std::thread consumer([&]() {
            MarketMessage out{};
            for (std::uint64_t i = 0U; i < kBatchSize; ++i) {
                while (!queue.try_pop(out)) {
                    cpu_relax();
                }
                checksum += out.sequence_number;
            }
        });

        for (std::uint64_t i = 1U; i <= kBatchSize; ++i) {
            MarketMessage msg = sample;
            msg.sequence_number = i;
            (void)queue.push_with_policy(msg, BackpressurePolicy::SpinWait, stop_flag);
        }

        consumer.join();
        benchmark::DoNotOptimize(checksum);
    }

    state.SetItemsProcessed(
        static_cast<std::int64_t>(state.iterations()) * static_cast<std::int64_t>(kBatchSize));
}

BENCHMARK(BM_BinaryProtocolEncode);
BENCHMARK(BM_BinaryProtocolDecode);
BENCHMARK(BM_MicrostructureOnMessage);

BENCHMARK_TEMPLATE(BM_QueueThroughput, SpscRingBuffer)
    ->Arg(1024)
    ->Arg(16384)
    ->Arg(65536)
    ->UseRealTime();

BENCHMARK_TEMPLATE(BM_QueueThroughput, MutexRingBuffer)
    ->Arg(1024)
    ->Arg(16384)
    ->Arg(65536)
    ->UseRealTime();

}