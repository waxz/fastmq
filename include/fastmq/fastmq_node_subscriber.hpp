#pragma once

#include "fastmq_node_common.hpp"
#include "fastmq_shm.hpp"
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace fastmq {

// =============================================================================
// 1. INLINE SUBSCRIBER (Adaptive Polling + Corruption Guard)
// =============================================================================

template <typename MsgT, size_t Capacity = 64>
class InlineSubscriber {
public:
    using RingType = InlineRing<MsgT, Capacity>;

    explicit InlineSubscriber(std::string topic_name, NodeOptions opts = {})
        : topic_(std::move(topic_name)), opts_(opts) {
        const auto deadline = std::chrono::steady_clock::now() + opts_.connect_timeout;
        bool created = false;
        bool not_ready = false;

        while (std::chrono::steady_clock::now() < deadline) {
            ring_ = open_or_create_shm<RingType>(topic_.c_str(), /*allow_create=*/false, created, &not_ready);
            if (ring_) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        if (!ring_) {
            if (not_ready) {  // the segment is there, its publisher still initialising it
                throw SegmentNotReady("[fastmq] Topic not initialised yet, InlineSubscriber: " + topic_);
            }
            throw std::runtime_error("[fastmq] Timed out connecting InlineSubscriber to topic: " + topic_);
        }
        sync_mode();  // broadcast: the cursor starts at the newest message (opts.from_oldest: the oldest)
    }

    ~InlineSubscriber() {
        if (opts_.unlink_on_exit) {
            shm_unlink(topic_.c_str());
        }
    }

    InlineSubscriber(const InlineSubscriber&) = delete;
    InlineSubscriber& operator=(const InlineSubscriber&) = delete;
    InlineSubscriber(InlineSubscriber&&) noexcept = default;
    InlineSubscriber& operator=(InlineSubscriber&&) noexcept = default;

    bool try_receive(MsgT& out_msg, bool* out_corrupted = nullptr) noexcept {
        if (sync_mode()) return ring_->try_read(cursor_, out_msg, dropped_, out_corrupted);
        return ring_->try_pop(out_msg, out_corrupted);
    }

    // broadcast mode: messages this subscriber missed (it fell a whole ring behind, or a slot was overwritten while it
    // was read). Queue mode: 0 (the publisher waits instead)
    uint64_t dropped() const noexcept { return dropped_; }

    // the topic's mode as the publisher set it
    bool broadcast() const noexcept { return ring_->broadcast(); }

    bool receive(MsgT& out_msg, std::chrono::milliseconds timeout = std::chrono::milliseconds(1000)) {
        bool corrupted = false;
        if (try_receive(out_msg, &corrupted)) return true;
        if (corrupted || opts_.policy == WaitPolicy::NonBlocking) return false;

        const auto deadline = std::chrono::steady_clock::now() + timeout;
        int idle_spins = 0;

        while (std::chrono::steady_clock::now() < deadline) {
            if (try_receive(out_msg, &corrupted)) {
                return true;
            }
            if (corrupted) {
                std::cerr << "[fastmq] Checksum corruption detected on topic: " << topic_ << "\n";
                return false;
            }

            if (opts_.policy == WaitPolicy::Hybrid && ++idle_spins > 200) {
                std::this_thread::sleep_for(opts_.sleep_interval);
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
        return false;
    }

    // pid and start time; the verified writer held by a pidfd, so asking every loop is cheap (WriterWatch)
    bool is_publisher_alive() const noexcept { return watch_.alive(*ring_); }

    // the writer's pid as the segment records it, without the liveness syscall (0: none; a crashed one stays)
    pid_t publisher_pid() const noexcept { return ring_->writer_pid.load(std::memory_order_acquire); }

    // something unread in the ring (does not consume)
    bool has_unread() noexcept { return sync_mode() ? ring_->has_unread_from(cursor_) : ring_->has_unread(); }

private:
    // true in broadcast mode; the first time it is seen, the cursor starts at the newest message (opts.from_oldest:
    // the oldest still in the ring), or, for a subscriber that was reading the topic as a queue, where it left off
    bool sync_mode() noexcept {
        if (!ring_->broadcast()) {
            cursor_set_ = false;
            was_queue_ = true;
            return false;
        }
        if (!cursor_set_) {
            const uint64_t w = ring_->write_idx.load(std::memory_order_acquire);
            if (was_queue_) cursor_ = ring_->read_idx.load(std::memory_order_acquire);
            else cursor_ = !opts_.from_oldest ? w : (w > Capacity ? w - Capacity : 0);
            cursor_set_ = true;
        }
        return true;
    }

    std::string topic_;
    NodeOptions opts_;
    ShmPtr<RingType> ring_{nullptr};
    mutable WriterWatch watch_;
    uint64_t cursor_ = 0;  // broadcast mode: this subscriber's next index
    bool cursor_set_ = false;
    bool was_queue_ = false;  // it has read this ring in queue mode
    uint64_t dropped_ = 0;
};

// =============================================================================
// 2. ARENA SUBSCRIBER (Zero-Copy PointClouds & Images)
// =============================================================================

template <size_t Capacity = 16, size_t ArenaBytes = 64 * 1024 * 1024>
class ArenaSubscriber {
public:
    using RingType = ArenaRing<Capacity, ArenaBytes>;

    explicit ArenaSubscriber(std::string topic_name, NodeOptions opts = {})
        : topic_(std::move(topic_name)), opts_(opts) {
        const auto deadline = std::chrono::steady_clock::now() + opts_.connect_timeout;
        bool created = false;
        bool not_ready = false;

        while (std::chrono::steady_clock::now() < deadline) {
            ring_ = open_or_create_shm<RingType>(topic_.c_str(), /*allow_create=*/false, created, &not_ready);
            if (ring_) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        if (!ring_) {
            if (not_ready) {  // the segment is there, its publisher still initialising it
                throw SegmentNotReady("[fastmq] Topic not initialised yet, ArenaSubscriber: " + topic_);
            }
            throw std::runtime_error("[fastmq] Timed out connecting ArenaSubscriber to topic: " + topic_);
        }
    }

    ~ArenaSubscriber() {
        if (opts_.unlink_on_exit) {
            shm_unlink(topic_.c_str());
        }
    }

    ArenaSubscriber(const ArenaSubscriber&) = delete;
    ArenaSubscriber& operator=(const ArenaSubscriber&) = delete;
    ArenaSubscriber(ArenaSubscriber&&) noexcept = default;
    ArenaSubscriber& operator=(ArenaSubscriber&&) noexcept = default;

    template <typename CallbackFn>
    bool receive_zero_copy(CallbackFn&& on_frame,
                           std::chrono::milliseconds timeout = std::chrono::milliseconds(1000)) {
        FrameDescriptor desc{};
        const uint8_t* data_ptr = nullptr;
        bool corrupted = false;

        auto dispatch = [&]() -> bool {
            if (ring_->try_read(desc, data_ptr, &corrupted)) {
                on_frame(desc, data_ptr);
                ring_->release_read(desc);
                return true;
            }
            return false;
        };

        if (dispatch()) return true;
        if (corrupted || opts_.policy == WaitPolicy::NonBlocking) return false;

        const auto deadline = std::chrono::steady_clock::now() + timeout;
        int idle_spins = 0;

        while (std::chrono::steady_clock::now() < deadline) {
            if (dispatch()) return true;
            if (corrupted) {
                std::cerr << "[fastmq] Arena descriptor corruption on topic: " << topic_ << "\n";
                return false;
            }

            if (opts_.policy == WaitPolicy::Hybrid && ++idle_spins > 500) {
                std::this_thread::sleep_for(opts_.sleep_interval);
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
        return false;
    }

    // pid and start time; the verified writer held by a pidfd, so asking every loop is cheap (WriterWatch)
    bool is_publisher_alive() const noexcept { return watch_.alive(*ring_); }

    // the writer's pid as the segment records it, without the liveness syscall (0: none; a crashed one stays)
    pid_t publisher_pid() const noexcept { return ring_->writer_pid.load(std::memory_order_acquire); }

    // something unread in the ring (does not consume)
    bool has_unread() noexcept { return ring_->has_unread(); }

private:
    std::string topic_;
    NodeOptions opts_;
    ShmPtr<RingType> ring_{nullptr};
    mutable WriterWatch watch_;
};

} // namespace fastmq
