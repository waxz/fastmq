#include "shm_ring.hpp"

int main() {
    std::cout << "[RecoveryRead PID " << getpid() << "] Attaching to lock-free ring...\n";

    bool created = false;
    // SharedRingBuffer* ring = open_or_create_shm(false, created);
    ShmPtr ring = open_or_create_shm(false, created);
    if (!ring) {
        std::cerr << "[RecoveryRead] Segment does not exist yet. Run crashed_node or recovery_write first.\n";
        return 1;
    }

    uint64_t r_idx = ring->read_idx.load(std::memory_order_relaxed);
    uint64_t w_idx = ring->write_idx.load(std::memory_order_acquire);

    std::cout << "[RecoveryRead] Current cursors -> read_idx: " << r_idx << ", write_idx: " << w_idx << "\n";

    // 1. Drain all committed slots up to write_idx
    while (r_idx < w_idx) {
        RingSlot& slot = ring->slots[r_idx & (RING_CAPACITY - 1)];
        uint64_t seq = slot.seq.load(std::memory_order_acquire);
        uint64_t expected_committed_seq = r_idx * 2 + 2;

        if (seq != expected_committed_seq) {
            std::cout << "[RecoveryRead] Slot " << r_idx << " sequence mismatch (got " << seq
                      << ", expected " << expected_committed_seq << "). Halting read.\n";
            break;
        }

        uint32_t actual_crc = compute_crc32(slot.payload);
        if (actual_crc != slot.checksum) {
            std::cout << "[RecoveryRead] CORRUPTION in slot " << r_idx << "! CRC mismatch!\n";
            break;
        }

        std::cout << "[RecoveryRead] Consumed Slot #" << r_idx
                  << " -> A=" << slot.payload.balance_a
                  << ", B=" << slot.payload.balance_b
                  << ", Text=\"" << slot.payload.text << "\" (CRC OK)\n";

        r_idx++;
        ring->read_idx.store(r_idx, std::memory_order_release);
    }

    // 2. Inspect the slot at write_idx to check if a crashed writer left an uncommitted write
    RingSlot& next_slot = ring->slots[w_idx & (RING_CAPACITY - 1)];
    uint64_t next_seq = next_slot.seq.load(std::memory_order_acquire);

    if (next_seq == w_idx * 2 + 1) {
        pid_t writer = ring->writer_pid.load(std::memory_order_acquire);
        std::cout << "[RecoveryRead] ALERT: Uncommitted/torn write detected at Slot #" << w_idx
                  << " (seq=" << next_seq << ", Writer PID=" << writer
                  << ", Alive=" << (is_process_alive(writer) ? "YES" : "NO") << ").\n";
        std::cout << "[RecoveryRead] Safely ignored torn slot without blocking!\n";
    } else {
        std::cout << "[RecoveryRead] Ring buffer is clean. No torn writes detected.\n";
    }

    // munmap(ring, sizeof(SharedRingBuffer));
    // No munmap(ring, ...) needed!
    // When `ring` goes out of scope at the end of main(), ShmUnmapper::operator() runs automatically.
    return 0;

}
