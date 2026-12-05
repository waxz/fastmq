#include "shm_ring.hpp"

int main() {
    std::cout << "[CrashedNode PID " << getpid() << "] Starting...\n";

    // Start fresh for the crash simulation
    shm_unlink(SHM_NAME);

    bool created = false;
    ShmPtr ring = open_or_create_shm(true, created);
    if (!ring) return 1;

    ring->writer_pid.store(getpid(), std::memory_order_release);

    // Helper lambda to publish a valid message
    auto push_valid = [&](int a, int b, const char* msg) {
        uint64_t idx = ring->write_idx.load(std::memory_order_relaxed);
        RingSlot& slot = ring->slots[idx & (RING_CAPACITY - 1)];

        // 1. Mark slot as "write in progress" (odd sequence number)
        slot.seq.store(idx * 2 + 1, std::memory_order_release);

        // 2. Write payload & CRC32
        slot.payload.balance_a = a;
        slot.payload.balance_b = b;
        std::snprintf(slot.payload.text, sizeof(slot.payload.text), "%s", msg);
        slot.checksum = compute_crc32(slot.payload);

        // 3. Commit slot (even sequence number) and advance write_idx
        slot.seq.store(idx * 2 + 2, std::memory_order_release);
        ring->write_idx.store(idx + 1, std::memory_order_release);
    };

    push_valid(600, 400, "Valid Msg #0");
    push_valid(750, 250, "Valid Msg #1");
    std::cout << "[CrashedNode] Committed 2 valid messages (write_idx = 2).\n";

    // Simulate a 3rd write that crashes mid-flight!
    uint64_t idx = ring->write_idx.load(std::memory_order_relaxed);
    RingSlot& torn_slot = ring->slots[idx & (RING_CAPACITY - 1)];

    // Mark slot dirty (odd sequence: 2 * 2 + 1 = 5)
    torn_slot.seq.store(idx * 2 + 1, std::memory_order_release);
    torn_slot.payload.balance_a = 100; // Corrupted invariant (100 + 250 != 1000)
    std::snprintf(torn_slot.payload.text, sizeof(torn_slot.payload.text), "TORN WRITE #2...");
    // Notice: checksum NOT updated, seq NOT committed to even, write_idx NOT incremented!

    std::cout << "[CrashedNode] Started Msg #2 (slot seq=" << torn_slot.seq.load()
              << "), simulating SIGKILL mid-write!\n";
    std::cout.flush();
    raise(SIGKILL);

    return 0;
}
