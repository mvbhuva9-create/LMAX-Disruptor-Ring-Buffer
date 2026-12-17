# LMAX Disruptor in C++20

A zero-copy, lock-free, single-producer multi-consumer ring buffer implemented in modern C++20, modeled after the LMAX Disruptor architecture for low-latency inter-thread messaging.

---

## Architecture & Pipeline

Unlike traditional multi-stage pipelines that copy messages across separate queues between threads, all producers and consumers share a **single pre-allocated `RingBuffer`** and coordinate progress via cache-aligned atomic `Sequence` cursors and `SequenceBarrier` dependency gates.

```text
                       ┌──► [ Risk Engine ]    (Sequence) ──┐
                       │                                    ▼
[ Producer ] ──► [ RingBuffer ]                    [ SequenceBarrier ]
(Sequence)             │                                    ▲
                       └──► [ WAL Logger ]     (Sequence) ──┘
                                                            │
                                                            ▼
                                                   [ Matching Engine ]
                                                       (Sequence)
```

### Execution Flow (4-Thread Diamond Pipeline)
1. **Producer (`next()` $\rightarrow$ `operator[]` $\rightarrow$ `publish()`):** Claims the next available slot, mutates the event struct in-place without copying, and publishes the cursor using `std::memory_order_release`. Wrap-around overwrites are gated against the final downstream consumer (`Matching Engine`).
2. **Parallel Stage-1 Consumers (`Risk Engine` & `WAL Logger`):** Both threads wait on `SequenceBarrier({&producer_cursor})` and read/process newly published slots **concurrently in-place** without locks or copying.
3. **Stage-2 Consumer (`Matching Engine`):** Waits on `SequenceBarrier({&risk_seq, &log_seq})`, ensuring that every event is processed by *both* upstream consumers (`std::min(risk_seq, log_seq) >= target_seq`) before execution.

---

## Key Low-Latency Techniques

* **Cache-Line Isolation (`alignas(64)`):** Every `Sequence` cursor is aligned to 64 bytes so producer and consumer cursors reside on separate L1 cache lines, eliminating false-sharing cache invalidation ping-pong across CPU cores.
* **Acquire-Release Memory Ordering:** Uses `std::memory_order_release` on cursor updates and `std::memory_order_acquire` on cross-thread reads to establish happens-before visibility without full sequential-consistency (`seq_cst`) fences, while keeping owner-local reads `relaxed`.
* **Power-of-2 Bitmask Indexing:** Enforces compile-time power-of-2 buffer sizing (`static_assert((Size & (Size - 1)) == 0)`) to replace modulo division (`%`) with a single bitwise `seq & (Size - 1)` instruction.
* **Batch Consumption & Hardware Spin-Wait:** `SequenceBarrier::wait_for()` returns the highest available sequence (`available`) so consumers batch-process all ready slots per atomic load, using `_mm_pause()` (`cpu_relax()`) during spin-waits to prevent memory-pipeline saturation.

---

## Project Structure

```text
disruptor/
├── CMakeLists.txt
├── include/
│   └── disruptor/
│       ├── sequence.hpp          # Cache-line aligned atomic cursor + cpu_relax()
│       ├── sequence_barrier.hpp  # Multi-dependency DAG gating barrier
│       └── ring_buffer.hpp       # Zero-copy SPMC ring buffer
├── tests/
│   └── test_diamond.cpp          # 1M-event 4-thread diamond correctness & TSan test
└── benchmarks/
    └── bench_latency.cpp         # Core-pinned end-to-end latency & throughput benchmark
```

---

## Build & Run

### 1. Concurrency Verification (ThreadSanitizer on Linux / WSL / macOS)
```bash
g++ -std=c++20 -O1 -g -pthread -fsanitize=thread -Iinclude tests/test_diamond.cpp -o test_diamond_tsan
./test_diamond_tsan
```

### 2. Release Build & Latency Benchmark
```bash
g++ -std=c++20 -O3 -march=native -pthread -Iinclude benchmarks/bench_latency.cpp -o bench_latency
./bench_latency
```


---

## Benchmark Results

### Test Environment
* **Processor:** AMD Ryzen AI 7 350
* **Memory:** 24 GB DDR5 @ 4800 MT/s
* **OS / Compiler:** Ubuntu on WSL2, GCC (`g++ -std=c++20 -O3 -march=native`)
* **Workload:** 1,000,000 events (after 100,000 warmup events) across 4 CPU-pinned threads (`Producer` $\rightarrow$ `Risk + Logger` $\rightarrow$ `Matching Engine`, 2 sequential thread hops)

### Performance Metrics

| Benchmark Configuration | Metric | Result |
| :--- | :--- | :--- |
| **Unthrottled (Core-Pinned)** | Max Throughput | **13.78 M events/sec** |
| **Unthrottled (Core-Pinned)** | p50 End-to-End Latency | **512 ns** |
| **Unthrottled (Core-Pinned)** | p99 End-to-End Latency | **276.3 µs** *(276,347 ns)* |
| **Unthrottled (Core-Pinned)** | p99.9 End-to-End Latency | **469.0 µs** *(468,963 ns)* |
| **Unthrottled (Unpinned)** | Throughput / p50 Latency | **11.69 M events/sec** / **446 ns** |
| **Paced @ 1M msg/sec (Core-Pinned)** | Unloaded p50 Latency | **326 ns** (~163 ns/hop) |

> **Note on Tail Latency:** Core pinning (`pthread_setaffinity_np`) improved unthrottled throughput by **+18%** (`11.69M` $\rightarrow$ `13.78M` events/sec) and cut p99.9 tail latency by nearly **5x** (`2.25 ms` $\rightarrow$ `469 µs`). Remaining tail spikes reflect Windows Hyper-V vCPU scheduling jitter inherent to WSL2 virtualization rather than user-space contention.