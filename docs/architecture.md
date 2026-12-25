# tradelytics-engine Architecture & Low-Latency Design

This document details the concurrency model, memory layout, wire protocol, and performance engineering decisions behind `tradelytics-engine`.

---

## 1. End-to-End Data Flow

The engine separates market data ingestion from decoding and analytics across a single-producer, single-consumer boundary:

1. **Generation & Encoding (Producer Thread):** `SyntheticFeedGenerator` produces deterministic `MarketMessage` structs (seeded `std::mt19937_64` with `Normal`, `HighVolatility`, and `Burst` regimes). Each message is serialized into a stack-allocated `EncodedFrame` (max 72 bytes) using explicit big-endian shifts and a Slicing-by-8 IEEE 802.3 CRC-32 trailer.
2. **Inter-Thread Transfer (Ring Buffer):** The producer pushes `EncodedFrame` into either `SpscRingBuffer<EncodedFrame>` (lock-free) or `MutexRingBuffer<EncodedFrame>` (mutex baseline) under the configured `BackpressurePolicy` (`SpinWait`, `YieldWait`, or `DropNewest`).
3. **Decoding & Validation (Consumer Thread):** The consumer pops frames, verifies magic bytes, protocol version, payload length, CRC-32 checksum, and semantic invariants, then validates monotonic ordering via `SequenceTracker`.
4. **Analytics & Telemetry (Consumer Thread):** `MicrostructureEngine` updates per-instrument top-of-book and VWAP metrics in $O(1)$ without heap allocations. In Latency Mode, `PerformanceMonitor` records queue transit (`dequeued_ns - ingest_ns`) and end-to-end (`completed_ns - ingest_ns`) latencies into preallocated vectors.

---

## 2. Lock-Free SPSC Ring Buffer & Memory Ordering

`include/tradelytics/concurrency/spsc_ring_buffer.hpp` implements a bounded SPSC ring buffer with zero dynamic allocations after construction.

### Cache-Line Isolation (`alignas(64)`)
Producer and consumer states live on separate 64-byte cache lines:
- `ProducerState`: owns `std::atomic<std::size_t> tail` and private `std::size_t cached_head`.
- `ConsumerState`: owns `std::atomic<std::size_t> head` and private `std::size_t cached_tail`.
- Immutable metadata (`capacity_`, `mask_`, `buffer_`) is separated from both hot write lines.

This eliminates **false sharing** (MESI cache-line ping-ponging) when producer and consumer execute on separate cores.

### Power-of-Two Indexing & Monotonic Counters
- `capacity_` is validated at construction via `std::has_single_bit(capacity)` ($\ge 2$).
- Slot indexing uses `index & mask_` (`mask_ = capacity_ - 1`), replacing modulo division with a single-cycle bitwise AND.
- `head` and `tail` are monotonically increasing `std::size_t` counters. Unsigned wraparound subtraction (`tail - head`) distinguishes empty (`tail == head`) from full (`tail - head == capacity_`) without sacrificing a sentinel slot.

### Acquire / Release Happens-Before Proof
- **Producer (`try_push`):**
  1. Loads `tail` with `memory_order_relaxed` (single writer).
  2. Checks fullness against `producer_.cached_head`. Only when full (`[[unlikely]]`) does it refresh `cached_head = consumer_.head.load(memory_order_acquire)`, synchronizing with the consumer's prior release of that slot.
  3. Writes `buffer_[tail & mask_] = item`.
  4. Publishes the slot via `producer_.tail.store(tail + 1, memory_order_release)`.
- **Consumer (`try_pop`):**
  1. Loads `head` with `memory_order_relaxed` (single writer).
  2. Checks emptiness against `consumer_.cached_tail`. Only when empty (`[[unlikely]]`) does it refresh `cached_tail = producer_.tail.load(memory_order_acquire)`, forming a **synchronizes-with** edge with the producer's release store so the slot write is guaranteed visible.
  3. Moves `out = std::move(buffer_[head & mask_])`.
  4. Releases the slot via `consumer_.head.store(head + 1, memory_order_release)`.

In steady state, the fast path performs **zero cross-core atomic loads**.

---

## 3. Binary Wire Protocol & Slicing-by-8 CRC-32

`include/tradelytics/protocol/binary_protocol.hpp` and `src/protocol/binary_protocol.cpp` define a deterministic, endian-independent wire format.

### Frame Layout

```text
+-----------------------------------+-----------------------------+------------------+
|         Header (36 bytes)         |  Payload (25 or 32 bytes)   | CRC-32 (4 bytes) |
+-----------------------------------+-----------------------------+------------------+