#pragma once

#include <atomic>
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <cstdio>
#include <csignal>
#include <memory>
#include <sys/mman.h>

constexpr const char* SHM_NAME = "/fastmq_zero_copy_arena";
constexpr uint32_t ARENA_MAGIC = 0x464D5132; // "FMQ2"
constexpr size_t RING_CAPACITY = 16;          // 16 in-flight descriptors
constexpr size_t DATA_ARENA_SIZE = 64 * 1024 * 1024; // 64 MB shared data pool

enum class PayloadType : uint32_t {
    IMAGE_RGB8 = 1,
    POINTCLOUD_XYZ = 2
};

// Lightweight metadata descriptor passed through the lock-free ring (32 bytes)
struct FrameDescriptor {
    uint64_t arena_offset; // Relative byte offset from arena_base (NEVER a raw pointer!)
    uint32_t byte_length;  // Actual size of this image or point cloud
    PayloadType type;
    uint32_t width;        // Image width or point count
    uint32_t height;       // Image height or 1 for unorganized cloud
    uint64_t timestamp_ns;
};

// Strictly 64 bytes (1 cache line per slot -> zero false sharing)
struct alignas(64) RingSlot {
    std::atomic<uint64_t> seq; // 0=empty, odd=writing, even=committed
    uint32_t descriptor_crc;   // Fast CRC32C of the 32-byte descriptor
    uint32_t reserved;
    FrameDescriptor desc;
};
static_assert(sizeof(RingSlot) == 64, "RingSlot must be exactly 1 cache line (64 bytes)");

struct SharedArenaRing {
    uint32_t magic;
    std::atomic<bool> initialized;
    std::atomic<pid_t> writer_pid;

    alignas(64) std::atomic<uint64_t> write_idx;
    uint64_t cached_read_idx;
    uint64_t arena_write_cursor; // Next byte offset in data_arena

    alignas(64) std::atomic<uint64_t> read_idx;
    alignas(64) std::atomic<uint64_t> arena_read_cursor; // Oldest unread byte offset

    RingSlot slots[RING_CAPACITY];

    // Large contiguous buffer for zero-copy images & point clouds
    alignas(64) uint8_t data_arena[DATA_ARENA_SIZE];

    // -------------------------------------------------------------------------
    // ZERO-COPY PRODUCER API: 1. Claim -> 2. Fill directly -> 3. Publish
    // -------------------------------------------------------------------------
    struct ClaimedFrame {
        RingSlot* slot;
        uint8_t* payload_ptr; // Direct pointer into shared data_arena!
        uint64_t slot_idx;
    };

    bool try_claim(size_t required_bytes, ClaimedFrame& out_claim) {
        if (required_bytes > DATA_ARENA_SIZE / 2) return false; // Single frame too large

        const uint64_t w_idx = write_idx.load(std::memory_order_relaxed);
        if (w_idx - cached_read_idx >= RING_CAPACITY) {
            cached_read_idx = read_idx.load(std::memory_order_acquire);
            if (w_idx - cached_read_idx >= RING_CAPACITY) {
                return false; // Control ring full (backpressure)
            }
        }

        // Wrap arena cursor to 0 if not enough contiguous bytes remain at the tail
        uint64_t offset = arena_write_cursor;
        if (offset + required_bytes > DATA_ARENA_SIZE) {
            offset = 0;
        }

        // Check that wrapping around doesn't overwrite unread frames in the arena
        uint64_t r_cursor = arena_read_cursor.load(std::memory_order_acquire);
        if (offset < r_cursor && (offset + required_bytes) > r_cursor) {
            return false; // Data arena full (consumer too slow)
        }

        RingSlot& slot = slots[w_idx & (RING_CAPACITY - 1)];
        slot.seq.store(w_idx * 2 + 1, std::memory_order_release); // Mark dirty

        slot.desc.arena_offset = offset;
        slot.desc.byte_length = static_cast<uint32_t>(required_bytes);

        out_claim = ClaimedFrame{&slot, &data_arena[offset], w_idx};
        return true;
    }

    void publish(const ClaimedFrame& claim, PayloadType type, uint32_t width, uint32_t height, uint64_t ts_ns) {
        claim.slot->desc.type = type;
        claim.slot->desc.width = width;
        claim.slot->desc.height = height;
        claim.slot->desc.timestamp_ns = ts_ns;

        // Advance arena cursor (aligned to 64 bytes for SIMD/AVX pointcloud reads!)
        uint64_t next_offset = (claim.slot->desc.arena_offset + claim.slot->desc.byte_length + 63) & ~63ULL;
        arena_write_cursor = (next_offset >= DATA_ARENA_SIZE) ? 0 : next_offset;

        // Commit descriptor & advance ring index
        claim.slot->seq.store(claim.slot_idx * 2 + 2, std::memory_order_release);
        write_idx.store(claim.slot_idx + 1, std::memory_order_release);
    }

    // -------------------------------------------------------------------------
    // ZERO-COPY CONSUMER API: Read directly from data_arena without memcpy
    // -------------------------------------------------------------------------
    bool try_read_zero_copy(FrameDescriptor& out_desc, const uint8_t*& out_data_ptr) {
        uint64_t r_idx = read_idx.load(std::memory_order_relaxed);
        uint64_t w_idx = write_idx.load(std::memory_order_acquire);
        if (r_idx >= w_idx) return false; // Queue empty

        RingSlot& slot = slots[r_idx & (RING_CAPACITY - 1)];
        uint64_t seq = slot.seq.load(std::memory_order_acquire);
        if (seq != r_idx * 2 + 2) return false; // Uncommitted or crashed mid-write

        // Bounds check against malicious/corrupted descriptor offsets
        if (slot.desc.arena_offset + slot.desc.byte_length > DATA_ARENA_SIZE) {
            return false; // Corrupted offset detected!
        }

        out_desc = slot.desc;
        out_data_ptr = &data_arena[slot.desc.arena_offset];
        return true;
    }

    void release_read(const FrameDescriptor& consumed_desc) {
        uint64_t r_idx = read_idx.load(std::memory_order_relaxed);
        uint64_t next_r_cursor = (consumed_desc.arena_offset + consumed_desc.byte_length + 63) & ~63ULL;
        arena_read_cursor.store(next_r_cursor, std::memory_order_release);
        read_idx.store(r_idx + 1, std::memory_order_release);
    }
};
