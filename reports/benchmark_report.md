# tradelytics-engine Benchmark Report

| Scenario | Queue | Mode | Regime | Messages | Capacity | Mean msg/s | Mean Time (ms) | Queue p50 (ns) | E2E p99 (ns) | E2E p99.9 (ns) | Dropped |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| throughput_100k_cap16k_normal | SpscRingBuffer | Throughput | Normal | 100000 | 16384 | 5055973.43 | 19.81 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_100k_cap16k_normal | MutexRingBuffer | Throughput | Normal | 100000 | 16384 | 2439730.49 | 41.39 | 0.00 | 0.00 | 0.00 | 0 |
| latency_100k_cap16k_normal | SpscRingBuffer | Latency | Normal | 100000 | 16384 | 4722943.83 | 21.24 | 26202.00 | 254715.33 | 274602.67 | 0 |
| latency_100k_cap16k_normal | MutexRingBuffer | Latency | Normal | 100000 | 16384 | 1635565.81 | 62.24 | 11903.67 | 346321.33 | 399263.00 | 0 |
| throughput_1m_cap1k_normal | SpscRingBuffer | Throughput | Normal | 1000000 | 1024 | 6057830.23 | 165.18 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap1k_normal | MutexRingBuffer | Throughput | Normal | 1000000 | 1024 | 2113240.03 | 473.37 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap16k_normal | SpscRingBuffer | Throughput | Normal | 1000000 | 16384 | 6546821.70 | 152.86 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap16k_normal | MutexRingBuffer | Throughput | Normal | 1000000 | 16384 | 2289394.98 | 438.78 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap64k_normal | SpscRingBuffer | Throughput | Normal | 1000000 | 65536 | 6004746.80 | 166.74 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap64k_normal | MutexRingBuffer | Throughput | Normal | 1000000 | 65536 | 2385745.75 | 420.69 | 0.00 | 0.00 | 0.00 | 0 |
| latency_1m_cap16k_normal | SpscRingBuffer | Latency | Normal | 1000000 | 16384 | 4750383.47 | 210.54 | 274.33 | 435948.33 | 495059.67 | 0 |
| latency_1m_cap16k_normal | MutexRingBuffer | Latency | Normal | 1000000 | 16384 | 1581203.62 | 633.01 | 1600.00 | 195665.00 | 416576.33 | 0 |
| throughput_1m_cap16k_highvol | SpscRingBuffer | Throughput | HighVolatility | 1000000 | 16384 | 6307480.76 | 158.89 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap16k_highvol | MutexRingBuffer | Throughput | HighVolatility | 1000000 | 16384 | 2555572.26 | 392.63 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap16k_burst | SpscRingBuffer | Throughput | Burst | 1000000 | 16384 | 5837775.95 | 172.06 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_1m_cap16k_burst | MutexRingBuffer | Throughput | Burst | 1000000 | 16384 | 2368437.24 | 422.53 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_10m_cap64k_normal | SpscRingBuffer | Throughput | Normal | 10000000 | 65536 | 6092792.55 | 1641.68 | 0.00 | 0.00 | 0.00 | 0 |
| throughput_10m_cap64k_normal | MutexRingBuffer | Throughput | Normal | 10000000 | 65536 | 2287200.90 | 4372.52 | 0.00 | 0.00 | 0.00 | 0 |

## SPSC vs. Mutex Throughput Speedup

| Scenario | SPSC Mean msg/s | Mutex Mean msg/s | Speedup (x) |
| :--- | ---: | ---: | ---: |
| latency_100k_cap16k_normal | 4722943.83 | 1635565.81 | 2.89x |
| latency_1m_cap16k_normal | 4750383.47 | 1581203.62 | 3.00x |
| throughput_100k_cap16k_normal | 5055973.43 | 2439730.49 | 2.07x |
| throughput_10m_cap64k_normal | 6092792.55 | 2287200.90 | 2.66x |
| throughput_1m_cap16k_burst | 5837775.95 | 2368437.24 | 2.46x |
| throughput_1m_cap16k_highvol | 6307480.76 | 2555572.26 | 2.47x |
| throughput_1m_cap16k_normal | 6546821.70 | 2289394.98 | 2.86x |
| throughput_1m_cap1k_normal | 6057830.23 | 2113240.03 | 2.87x |
| throughput_1m_cap64k_normal | 6004746.80 | 2385745.75 | 2.52x |
