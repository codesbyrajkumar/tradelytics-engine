#include <atomic>
#include <cstddef>

#include <benchmark/benchmark.h>

namespace {

void BM_AtomicRelaxedIncrement(benchmark::State& state) {
    std::atomic<std::size_t> counter{0};
    for (auto _ : state) {
        counter.fetch_add(1, std::memory_order_relaxed);
    }
    benchmark::DoNotOptimize(counter.load(std::memory_order_relaxed));
}

BENCHMARK(BM_AtomicRelaxedIncrement);

}
