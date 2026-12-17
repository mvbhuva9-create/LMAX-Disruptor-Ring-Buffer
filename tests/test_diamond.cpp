#include "disruptor/ring_buffer.hpp"
#include "disruptor/sequence.hpp"
#include "disruptor/sequence_barrier.hpp"

#include <cassert>
#include <iostream>
#include <thread>

using namespace disruptor;

struct OrderEvent {
    i64 id = 0;
    double price = 0.0;
    bool risk_checked = false;
    bool logged = false;
};

int main() {
    constexpr i64 N = 1'000'000;
    RingBuffer<OrderEvent, 1024> rb;

    // Three cursors for each consumer (in this case only three, we can have multiple)
    Seq risk_seq;
    Seq log_seq;
    Seq match_seq;

    //Tells the RingBuffer to never overwrite slots until the final consumer (match_seq) finishes
    rb.set_gating_sequences({&match_seq});

    //Defines the dependency graph via SequenceBarriers. Now we have made match_seq the slowest cursor.
    // risk and log wait for the ring buffer to finish, match waits for both, the ring buffer then waits for match to finish (its a loop ahead)
    SequenceBarrier risk_barrier({&rb.cursor()});            
    SequenceBarrier log_barrier({&rb.cursor()});             
    SequenceBarrier match_barrier({&risk_seq, &log_seq});    

    // Producer events
    std::thread producer([&]() {
        for (i64 i = 0; i < N; ++i) {
            i64 slot = rb.next();
            rb[slot] = OrderEvent{i, 100.0 + static_cast<double>(i), false, false};
            rb.publish(slot);
        }
    });

    // Consumer 1A (parallel)
    std::thread risk_consumer([&]() {
        i64 next_seq = 0;
        while (next_seq < N) {
            i64 available = risk_barrier.wait_for(next_seq);
            for (i64 s = next_seq; s <= available; ++s) {
                rb[s].risk_checked = true;
            }
            risk_seq.set(available);
            next_seq = available + 1;
        }
    });

    // Consumer 1B (parallel)
    std::thread log_consumer([&]() {
        i64 next_seq = 0;
        while (next_seq < N) {
            i64 available = log_barrier.wait_for(next_seq);
            for (i64 s = next_seq; s <= available; ++s) {
                rb[s].logged = true;
            }
            log_seq.set(available);
            next_seq = available + 1;
        }
    });

    // Consumer 2
    std::thread match_consumer([&]() {
        i64 next_seq = 0;
        while (next_seq < N) {
            i64 available = match_barrier.wait_for(next_seq);
            for (i64 s = next_seq; s <= available; ++s) {
                assert(rb[s].id == s);
                assert(rb[s].risk_checked);
                assert(rb[s].logged);
            }
            match_seq.set(available);
            next_seq = available + 1;
        }
    });

    producer.join();
    risk_consumer.join();
    log_consumer.join();
    match_consumer.join();
    // Diamond is the DAG shape 
    std::cout << "Disruptor Diamond Pipeline passed 1,000,000 events across 4 threads!\n";
    return 0;
}