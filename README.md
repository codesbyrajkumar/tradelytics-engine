# tradelytics-engine

[![CI](https://github.com/codesbyrajkumar/tradelytics-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/codesbyrajkumar/tradelytics-engine/actions/workflows/ci.yml)
[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)](https://en.cppreference.com/w/cpp/20)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A deterministic, zero-steady-state-allocation **C++20 lock-free market data processing and microstructure analytics engine**, benchmarked head-to-head against a mutex-synchronized baseline and paired with an interactive **Streamlit + Plotly** performance dashboard.

---

## Key Engineering Highlights

- **Lock-Free SPSC Ring Buffer (`SpscRingBuffer`):** Power-of-two bitmask indexing, `alignas(64)` cache-line isolation between producer and consumer state, thread-private cached peer indices to minimize cross-core MESI coherency traffic, and C++20 Acquire/Release atomic memory ordering.
- **Explicit Big-Endian Binary Wire Protocol:** Fixed-width binary framing (`Trade`, `Quote`, `Snapshot`) with `std::span` bounds checking and **Slicing-by-8 IEEE 802.3 CRC-32** checksum verification (**82.8 ns** encode / **75.9 ns** decode).
- **Multithreaded Pipeline & Backpressure:** Queue-agnostic `MarketDataPipeline<QueueTemplate>` supporting `SpinWait`, `YieldWait`, and `DropNewest` policies, optional Linux CPU core pinning (`pthread_setaffinity_np`), `SequenceTracker` gap/duplicate/out-of-order validation, and lossless graceful shutdown draining.
- **Real-Time Microstructure Analytics (`MicrostructureEngine`):** $O(1)$ preallocated instrument table computing top-of-book **Spread**, **Midprice**, **Relative Spread**, **Microprice**, **Order Book Imbalance (OBI)**, and fixed-point **VWAP** in **6.11 ns/msg** (**163.9M msg/s**).
- **Deterministic Recording & Replay:** Versioned binary recording format (`MarketDataRecorder` / `MarketDataReplayer`) with `MaxThroughput` and `Timed` (`--speed`) replay modes.
- **Verified Correctness & CI:** **91 GoogleTest unit and concurrency stress tests** passing with **0 memory errors, 0 undefined behavior, and 0 data races** across **GCC/Clang Release**, **ASan + UBSan**, and **ThreadSanitizer (TSan)** in GitHub Actions.
- **Interactive Web Dashboard:** Streamlit + Plotly dashboard (`dashboard/app.py`) managed with `uv`, displaying committed benchmark charts in cloud mode and executing live C++20 pipeline runs when built locally.

---

## Architecture Overview

```text
SyntheticFeedGenerator (Normal / HighVolatility / Burst)
        │
        ▼
Binary Wire Encoder (Big-Endian + Slicing-by-8 IEEE 802.3 CRC-32)
        │
        ▼
┌───────────────────────────────┐      ┌────────────────────────────────────────┐
│        Producer Thread        │ ───▶ │   SpscRingBuffer / MutexRingBuffer     │
│ (Backpressure + Core Pinning) │      │ (Power-of-Two, alignas(64), Acq/Rel)   │
└───────────────────────────────┘      └────────────────────────────────────────┘
                                                           │
                                                           ▼
┌───────────────────────────────┐      ┌────────────────────────────────────────┐
│     MicrostructureEngine      │ ◀─── │            Consumer Thread             │
│ (Spread, Mid, Micro, VWAP,    │      │  Binary Decoder → SequenceTracker      │
│  OBI) + PerformanceMonitor    │      │  (Gap / Duplicate / OOO Validation)    │
└───────────────────────────────┘      └────────────────────────────────────────┘