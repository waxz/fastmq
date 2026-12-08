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
    // Inline topics: broadcast mode (any number of subscribers, each gets every message; the publisher never waits and
    // a subscriber that falls a whole ring behind skips ahead, counted in dropped()). Set on the publisher; a
    // subscriber follows the topic's mode. false: queue mode (one subscriber, backpressure).
    bool broadcast = false;
    // Subscriber, broadcast mode: where its cursor starts. false: at the newest message (it joins a running topic and
    // reads what comes next). true: at the oldest message still in the ring (it was waiting for this segment, so
    // everything in it was published since: a subscriber that started before its publisher, or a publisher that
    // started over on a fresh segment).
    bool from_oldest = false;
};

} // namespace fastmq
