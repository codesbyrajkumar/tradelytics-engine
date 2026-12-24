# tradelytics-engine Benchmark Report

| Scenario | Queue | Mode | Regime | Messages | Capacity | Mean msg/s | Mean Time (ms) | Queue p50 (ns) | E2E p99 (ns) | E2E p99.9 (ns) | Dropped |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| quick_throughput_50k_cap16k | SpscRingBuffer | Throughput | Normal | 50000 | 16384 | 3106865.20 | 16.20 | 0.00 | 0.00 | 0.00 | 0 |
| quick_throughput_50k_cap16k | MutexRingBuffer | Throughput | Normal | 50000 | 16384 | 1910551.17 | 26.37 | 0.00 | 0.00 | 0.00 | 0 |
| quick_latency_50k_cap16k | SpscRingBuffer | Latency | Normal | 50000 | 16384 | 2904259.02 | 17.35 | 489.00 | 21184.00 | 30999.50 | 0 |
| quick_latency_50k_cap16k | MutexRingBuffer | Latency | Normal | 50000 | 16384 | 1725275.49 | 29.43 | 981176.50 | 2181294.50 | 2189760.00 | 0 |

## SPSC vs. Mutex Throughput Speedup

| Scenario | SPSC Mean msg/s | Mutex Mean msg/s | Speedup (x) |
| :--- | ---: | ---: | ---: |
| quick_latency_50k_cap16k | 2904259.02 | 1725275.49 | 1.68x |
| quick_throughput_50k_cap16k | 3106865.20 | 1910551.17 | 1.63x |
