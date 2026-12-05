#include "shm_ring.hpp"
#include <string>

int main(int argc, char* argv[]) {
    bool cleanup_on_exit = (argc > 1 && std::string(argv[1]) == "--cleanup");
    std::cout << "[RecoveryWrite PID " << getpid() << "] Starting...\n";

    // Automatically creates & initializes the segment if missing, or attaches if existing
    bool created = false;
    // SharedRingBuffer* ring = open_or_create_shm(true, created);
    // if (!ring) return 1;

    ShmPtr ring = open_or_create_shm(false, created);
    if (!ring) {
        return 1;
    }

    if (created) {
        std::cout << "[RecoveryWrite] Segment was missing -> Automatically CREATED & initialized fresh ring!\n";
    } else {
        std::cout << "[RecoveryWrite] Attached to existing ring buffer.\n";

        // Verify previous writer is dead before taking over producer role
        pid_t prev_writer = ring->writer_pid.load(std::memory_order_acquire);
        if (prev_writer != 0 && prev_writer != getpid() && is_process_alive(prev_writer)) {
            std::cerr << "[RecoveryWrite] Error: Active writer PID " << prev_writer << " is still running!\n";
            // munmap(ring, sizeof(SharedRingBuffer));
            return 1;
        }
        if (prev_writer != 0) {
            std::cout << "[RecoveryWrite] Confirmed previous writer PID " << prev_writer << " is dead.\n";
        }
    }

    // Claim writer ownership
    ring->writer_pid.store(getpid(), std::memory_order_release);

    // Inspect slot at current write_idx for torn writes left by crashed producer
    uint64_t idx = ring->write_idx.load(std::memory_order_relaxed);
    RingSlot& slot = ring->slots[idx & (RING_CAPACITY - 1)];
    uint64_t current_seq = slot.seq.load(std::memory_order_acquire);

    if (current_seq == idx * 2 + 1) {
        std::cout << "[RecoveryWrite] Detected dirty/uncommitted write in Slot #" << idx
                  << " (seq=" << current_seq << ", partial text=\"" << slot.payload.text << "\").\n";
        std::cout << "[RecoveryWrite] Overwriting and repairing Slot #" << idx << "...\n";
    }

    // Write valid replacement/next message
    slot.seq.store(idx * 2 + 1, std::memory_order_release);
    slot.payload.balance_a = 500;
    slot.payload.balance_b = 500; // Valid invariant: 500 + 500 == 1000
    std::snprintf(slot.payload.text, sizeof(slot.payload.text), "Recovered Msg #%lu by PID %d", idx, getpid());
    slot.checksum = compute_crc32(slot.payload);

    // Commit slot and advance write_idx
    slot.seq.store(idx * 2 + 2, std::memory_order_release);
    ring->write_idx.store(idx + 1, std::memory_order_release);

    std::cout << "[RecoveryWrite] Successfully committed Slot #" << idx
              << " (CRC=0x" << std::hex << slot.checksum << std::dec << ").\n";

    // munmap(ring, sizeof(SharedRingBuffer));
    // No munmap(ring, ...) needed!
    // When `ring` goes out of scope at the end of main(), ShmUnmapper::operator() runs automatically.
    if (cleanup_on_exit) {
        std::cout << "[RecoveryWrite] Unlinking shared memory (--cleanup specified).\n";
        shm_unlink(SHM_NAME);
    }

    return 0;
}
