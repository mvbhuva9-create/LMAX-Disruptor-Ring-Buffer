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

class SequenceBarrier{
    std::vector <const Seq*> dep_;
    // We store a vector of pointers solely for reading. needs to be pointers because we cant copy the atomics
    i64 get_min() const {
        i64 min_seq=dep_[0]->get();
        for(size_t i=1;i<dep_.size();i++){
            min_seq=std::min(min_seq,dep_[i]->get());
        }
        return min_seq;
    }
    public:
    // the constructor initializes dep_ to deps and then check its not empty (needed for get_min())
    // use move to move the pointer instead of copying the param
    explicit SequenceBarrier(std:: vector<const Seq*> deps) : dep_(std::move(deps)){
        assert(!dep_.empty());
    }
    // Waits until min is greater than target_seq (all dependencies are done)
    i64 wait_for(i64 target_seq) const {
        i64 available=get_min();
        while(available<target_seq){
            cpu_relax();
            available=get_min();
        }
        return available;
    }
};
}