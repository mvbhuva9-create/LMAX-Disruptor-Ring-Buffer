#pragma once
#include <array>
#include <iostream>
#include <cassert>
#include <atomic>
#include <thread>
#include <vector>
#include <algorithm>
#include "sequence.hpp"

namespace disruptor{

template <typename T, size_t Size>
class RingBuffer {
    static_assert(((Size & (Size - 1)) == 0), "Size must be a power of 2");
    std::array<T, Size> buffer_{};
    Seq producer_cursor_;      
    // no need to make this an atomic. the consumer threads cannot read it and only the one producer thread does 
    i64 next_seq_ = 0;                         
    std::vector<const Seq*> gating_sequences_; 
    // finds the downstream/slowest consumer and waits for it to read before overwriting 
    i64 get_min_gating() const {
        i64 min_seq = gating_sequences_[0]->get();
        for (size_t i = 1; i < gating_sequences_.size(); ++i) {
            min_seq = std::min(min_seq, gating_sequences_[i]->get());
        }
        return min_seq;
    }

public:
    void set_gating_sequences(std::vector<const Seq*> gates) {
        gating_sequences_ = std::move(gates);
        assert(!gating_sequences_.empty());
    }

    i64 next() {
        i64 seq = next_seq_++;
        while (seq - static_cast<i64>(Size) > get_min_gating()) {
            // Waits for the slowest consumer/reader to finish
            cpu_relax();
        }
        return seq;
    }

    T& operator[](i64 seq) {
        return buffer_[seq & (Size - 1)];
    }

    void publish(i64 seq) {
        producer_cursor_.set(seq);
    }

    const Seq& cursor() const {
        return producer_cursor_;
    }
};
}