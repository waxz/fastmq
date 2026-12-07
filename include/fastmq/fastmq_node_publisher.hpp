#pragma once

#include "fastmq_node_common.hpp"
#include "fastmq_shm.hpp"
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>

namespace fastmq {

// =============================================================================
// 1. INLINE PUBLISHER (Small Control / IMU / Odometry Messages)
// =============================================================================

template <typename MsgT, size_t Capacity = 64>
class InlinePublisher {
public:
    using RingType = InlineRing<MsgT, Capacity>;

    explicit InlinePublisher(std::string topic_name, NodeOptions opts = {})
        : topic_(std::move(topic_name)), opts_(opts) {
        bool created = false;
        ring_ = open_or_create_shm<RingType>(topic_.c_str(), /*allow_create=*/true, created, nullptr, opts_.broadcast);
        if (!ring_) {
            throw std::runtime_error("[fastmq] Failed to open/create InlinePublisher topic: " + topic_);
        }

        // Claim producer ownership atomically (refused if another live publisher, or one in this process, has it),
        // then repair what a crashed previous writer left, and set the mode this publisher asks for.
        claim_writer(*ring_, topic_);
        if (!created) {
            recover_from_previous_writer();
            if (ring_->broadcast() != opts_.broadcast) ring_->set_broadcast(opts_.broadcast);
        }
    }

    ~InlinePublisher() {
        if (ring_) {
            pid_t expected = getpid();
            ring_->writer_pid.compare_exchange_strong(expected, 0, std::memory_order_release);
        }
        if (opts_.unlink_on_exit) {
            shm_unlink(topic_.c_str());
        }
    }

    InlinePublisher(const InlinePublisher&) = delete;
    InlinePublisher& operator=(const InlinePublisher&) = delete;
    InlinePublisher(InlinePublisher&&) noexcept = default;
    InlinePublisher& operator=(InlinePublisher&&) noexcept = default;

    bool publish(const MsgT& msg, std::chrono::milliseconds timeout = std::chrono::milliseconds(50)) noexcept {
        if (opts_.policy == WaitPolicy::NonBlocking || opts_.broadcast) {
            return ring_->try_push(msg, opts_.broadcast);
        }
        return ring_->push(msg, timeout);
    }

    bool try_publish(const MsgT& msg) noexcept {
        return ring_->try_push(msg, opts_.broadcast);
    }

private:
    void recover_from_previous_writer() {  // called as the owner (claim_writer)
        if (ring_->has_torn_write()) {
            const uint64_t w_idx = ring_->write_idx.load(std::memory_order_relaxed);
            RingSlot<MsgT>& dirty_slot = ring_->slots[w_idx & (Capacity - 1)];
            dirty_slot.seq.store(0, std::memory_order_release);
            std::cerr << "[fastmq] Recovered torn slot #" << w_idx << " on topic " << topic_ << "\n";
        }
    }

    std::string topic_;
    NodeOptions opts_;
    ShmPtr<RingType> ring_{nullptr};
};

// =============================================================================
// 2. ARENA PUBLISHER (Zero-Copy PointClouds & Images)
// =============================================================================

template <size_t Capacity = 16, size_t ArenaBytes = 64 * 1024 * 1024>
class ArenaPublisher {
public:
    using RingType = ArenaRing<Capacity, ArenaBytes>;
    using ClaimedFrame = typename RingType::ClaimedFrame;

    explicit ArenaPublisher(std::string topic_name, NodeOptions opts = {})
        : topic_(std::move(topic_name)), opts_(opts) {
        bool created = false;
        ring_ = open_or_create_shm<RingType>(topic_.c_str(), /*allow_create=*/true, created);
        if (!ring_) {
            throw std::runtime_error("[fastmq] Failed to open/create ArenaPublisher topic: " + topic_);
        }

        claim_writer(*ring_, topic_);
        if (!created) {
            recover_from_previous_writer();
        }
    }

    ~ArenaPublisher() {
        if (ring_) {
            pid_t expected = getpid();
            ring_->writer_pid.compare_exchange_strong(expected, 0, std::memory_order_release);
        }
        if (opts_.unlink_on_exit) {
            shm_unlink(topic_.c_str());
        }
    }

    ArenaPublisher(const ArenaPublisher&) = delete;
    ArenaPublisher& operator=(const ArenaPublisher&) = delete;
    ArenaPublisher(ArenaPublisher&&) noexcept = default;
    ArenaPublisher& operator=(ArenaPublisher&&) noexcept = default;

    bool try_claim(size_t byte_length, ClaimedFrame& out_frame) noexcept {
        return ring_->try_claim(byte_length, out_frame);
    }

    void publish(const ClaimedFrame& frame, uint32_t payload_type,
                 uint32_t width, uint32_t height, uint64_t timestamp_ns) noexcept {
        ring_->publish(frame, payload_type, width, height, timestamp_ns);
    }

private:
    void recover_from_previous_writer() {  // called as the owner (claim_writer)
        if (ring_->has_torn_write()) {
            const uint64_t w_idx = ring_->write_idx.load(std::memory_order_relaxed);
            RingSlot<FrameDescriptor>& dirty_slot = ring_->slots[w_idx & (Capacity - 1)];
            dirty_slot.seq.store(0, std::memory_order_release);
            std::cerr << "[fastmq] Recovered torn arena slot #" << w_idx << " on topic " << topic_ << "\n";
        }
    }

    std::string topic_;
    NodeOptions opts_;
    ShmPtr<RingType> ring_{nullptr};
};

} // namespace fastmq
