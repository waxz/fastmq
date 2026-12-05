#pragma once

#include <chrono>

namespace fastmq {

enum class WaitPolicy {
    NonBlocking, // Immediate return (for custom event loops / timers)
    BusySpin,    // 100% core usage, ~0.3 us latency (real-time control loops)
    Hybrid       // Spin briefly then sleep (default: ~1-3% CPU, <100 us latency)
};

struct NodeOptions {
    WaitPolicy policy = WaitPolicy::Hybrid;
    std::chrono::microseconds sleep_interval{100}; // Used when policy == WaitPolicy::Hybrid
    std::chrono::milliseconds connect_timeout{2000};
    bool unlink_on_exit = false;
};

} // namespace fastmq
