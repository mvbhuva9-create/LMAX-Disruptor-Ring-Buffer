#pragma once
#include <cstdint>
#include <atomic>

// Cross platform wait loop helper
#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
inline void cpu_relax() noexcept { _mm_pause(); }
#elif defined(__aarch64__)
inline void cpu_relax() noexcept { asm volatile("yield" ::: "memory"); }
#else
inline void cpu_relax() noexcept {}
#endif

// Making all in disruptor namespace so I know in the future which namespace it came from (no overlaps)
namespace disruptor {
using i64 = std::int64_t;

struct alignas(64) Seq {
    std::atomic<i64> val{-1};
    // The read-only functions are declared with const so that it cannot alter any data
    i64 get() const {
        return val.load(std::memory_order_acquire);
    }
    i64 get_relaxed() const {
        return val.load(std::memory_order_relaxed);
    } 
    void set(i64 new_val){
        val.store(new_val, std::memory_order_release);
    }
};
}