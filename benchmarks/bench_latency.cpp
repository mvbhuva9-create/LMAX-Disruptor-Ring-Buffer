#include "disruptor/ring_buffer.hpp"
#include "disruptor/sequence.hpp"
#include "disruptor/sequence_barrier.hpp"

#include <algorithm>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <thread>
#include <vector>

using namespace disruptor;
using Clock = std::chrono::steady_clock;

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
inline void pin_thread(int cpu_id) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpu_id, &cpuset);
    pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}
#else
inline void pin_thread(int) {}
#endif

struct BenchEvent {
    i64 id = 0;
    Clock::time_point publish_time{};
    bool risk_ok = false;
    bool logged = false;
};

int main() {
    constexpr i64 WARMUP = 100'000;
    constexpr i64 N = 1'000'000;
    constexpr i64 TOTAL = WARMUP + N;

    RingBuffer<BenchEvent, 4096> rb;

    Seq risk_seq;
    Seq log_seq;
    Seq match_seq;
    // same Diamond structure as our test
    rb.set_gating_sequences({&match_seq});

    SequenceBarrier risk_barrier({&rb.cursor()});
    SequenceBarrier log_barrier({&rb.cursor()});
    SequenceBarrier match_barrier({&risk_seq, &log_seq});

    std::vector<i64> latencies_ns(N);
    Clock::time_point bench_start, bench_end;

    std::thread producer([&]() {
        pin_thread(0);
        for (i64 i = 0; i < TOTAL; ++i) {
            if (i == WARMUP) bench_start = Clock::now();
            if(i==WARMUP) {
            auto target = bench_start + std::chrono::nanoseconds((i - WARMUP) * 1000);
            while (Clock::now() < target) {
                cpu_relax();
            }
        }
            i64 slot = rb.next();
            rb[slot].id = i;
            rb[slot].risk_ok = false;
            rb[slot].logged = false;
            rb[slot].publish_time = Clock::now();
            rb.publish(slot);
        }
    });

    std::thread risk_consumer([&]() {
        pin_thread(1);
        i64 next_seq = 0;
        while (next_seq < TOTAL) {
            i64 available = risk_barrier.wait_for(next_seq);
            for (i64 s = next_seq; s <= available; ++s) {
                rb[s].risk_ok = true;
            }
            risk_seq.set(available);
            next_seq = available + 1;
        }
    });

    std::thread log_consumer([&]() {
        pin_thread(2);
        i64 next_seq = 0;
        while (next_seq < TOTAL) {
            i64 available = log_barrier.wait_for(next_seq);
            for (i64 s = next_seq; s <= available; ++s) {
                rb[s].logged = true;
            }
            log_seq.set(available);
            next_seq = available + 1;
        }
    });

    std::thread match_consumer([&]() {
        pin_thread(3);
        i64 next_seq = 0;
        while (next_seq < TOTAL) {
            i64 available = match_barrier.wait_for(next_seq);
            auto now = Clock::now();
            for (i64 s = next_seq; s <= available; ++s) {
                if (s >= WARMUP) {
                    latencies_ns[s - WARMUP] =
std::chrono::duration_cast<std::chrono::nanoseconds>(now - rb[s].publish_time).count();
                }
            }
            match_seq.set(available);
            next_seq = available + 1;
        }
        bench_end = Clock::now();
    });

    producer.join();
    risk_consumer.join();
    log_consumer.join();
    match_consumer.join();

    std::sort(latencies_ns.begin(), latencies_ns.end());
    double total_sec =
        std::chrono::duration<double>(bench_end - bench_start).count();
    double throughput_mops = (static_cast<double>(N) / total_sec) / 1e6;

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "=== LMAX Disruptor Diamond Benchmark (1M Events, 4 Threads) ===\n";
    std::cout << "Throughput : " << throughput_mops << " M events/sec\n";
    std::cout << "p50 Latency: " << latencies_ns[N * 50 / 100] << " ns\n";
    std::cout << "p99 Latency: " << latencies_ns[N * 99 / 100] << " ns\n";
    std::cout << "p99.9 Lat. : " << latencies_ns[N * 999 / 1000] << " ns\n";
    return 0;
}