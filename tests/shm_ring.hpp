#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <csignal>
#include <iostream>
#include <cerrno>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

#include <memory>
#include <new>
#include <chrono>
#include <thread>

#if defined(__x86_64__) || defined(_M_X64)
    #include <immintrin.h>
    #define CPU_RELAX() _mm_pause()
#elif defined(__aarch64__)
    #define CPU_RELAX() asm volatile("yield" ::: "memory")
#else
    #define CPU_RELAX() std::this_thread::yield()
#endif



struct MessagePayload {
    int balance_a;
    int balance_b; // Invariant: balance_a + balance_b == 1000
    char text[64];
};



#if defined(__SSE4_2__)
    #include <nmmintrin.h>
#elif defined(__ARM_FEATURE_CRC32)
    #include <arm_acle.h>
#endif

// Align payload to 16-byte boundary (offset 16)
struct alignas(64) RingSlot {
    std::atomic<uint64_t> seq; // Offset 0..7
    uint32_t checksum;         // Offset 8..11
    uint32_t reserved;         // Offset 12..15 (eliminates 4-byte misalignment)
    MessagePayload payload;    // Offset 16..87
};

// Use std::memcpy in compute_crc32 to avoid strict-aliasing / unaligned uint64_t* dereference
inline uint32_t compute_crc32(const MessagePayload& data) {
    const auto* p8 = reinterpret_cast<const uint8_t*>(&data);
    size_t len = sizeof(MessagePayload);

#if defined(__SSE4_2__)
    uint64_t crc = 0xFFFFFFFF;
    while (len >= 8) {
        uint64_t chunk;
        std::memcpy(&chunk, p8, sizeof(uint64_t));
        crc = _mm_crc32_u64(crc, chunk);
        p8 += 8;
        len -= 8;
    }
    while (len > 0) {
        crc = _mm_crc32_u8(static_cast<uint32_t>(crc), *p8++);
        --len;
    }
    return static_cast<uint32_t>(~crc);
#else
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < len; ++i) {
        crc ^= p8[i];
        for (int j = 0; j < 8; ++j) {
            crc = (crc >> 1) ^ (0xEDB88320 & -(crc & 1));
        }
    }
    return ~crc;
#endif
}



constexpr const char* SHM_NAME = "/demo_lockfree_ring";
constexpr uint32_t RING_MAGIC = 0x4C465231; // "LFR1"
constexpr size_t RING_CAPACITY = 8;         // Must be a power of 2

// Ensure lock-free atomics are safe across shared memory processes
static_assert(std::atomic<uint64_t>::is_always_lock_free, "64-bit atomics must be lock-free");
static_assert(std::atomic<pid_t>::is_always_lock_free, "pid_t atomics must be lock-free");


 


struct SharedRingBuffer {
    uint32_t magic;
    std::atomic<bool> initialized;
    std::atomic<pid_t> writer_pid;

    alignas(64) std::atomic<uint64_t> write_idx;
    uint64_t cached_read_idx; // Producer-private cache of read_idx (avoids cross-core cache misses)

    alignas(64) std::atomic<uint64_t> read_idx;
    RingSlot slots[RING_CAPACITY];

    // Non-blocking push: returns false immediately if the ring buffer is full
    bool try_push(int balance_a, int balance_b, const char* text) {
        const uint64_t w_idx = write_idx.load(std::memory_order_relaxed);

        // 1. Fast path: check against producer's cached read_idx first
        if (w_idx - cached_read_idx >= RING_CAPACITY) {
            // 2. Slow path: refresh from the consumer's atomic read_idx
            cached_read_idx = read_idx.load(std::memory_order_acquire);
            if (w_idx - cached_read_idx >= RING_CAPACITY) {
                return false; // Ring is genuinely full -> apply backpressure!
            }
        }

        RingSlot& slot = slots[w_idx & (RING_CAPACITY - 1)];

        // Mark slot as dirty/in-progress (odd sequence)
        slot.seq.store(w_idx * 2 + 1, std::memory_order_release);

        // Write payload & hardware CRC32C
        slot.payload.balance_a = balance_a;
        slot.payload.balance_b = balance_b;
        std::snprintf(slot.payload.text, sizeof(slot.payload.text), "%s", text);
        slot.checksum = compute_crc32(slot.payload);

        // Commit slot (even sequence) and publish write_idx
        slot.seq.store(w_idx * 2 + 2, std::memory_order_release);
        write_idx.store(w_idx + 1, std::memory_order_release);
        return true;
    }

    // Backpressure push: spins briefly with CPU_RELAX, then yields until space frees or timeout expires
    bool push_with_backpressure(int balance_a, int balance_b, const char* text,
                                std::chrono::milliseconds timeout = std::chrono::milliseconds(100)) {
        if (try_push(balance_a, balance_b, text)) {
            return true;
        }

        const auto deadline = std::chrono::steady_clock::now() + timeout;
        int spin_count = 0;

        while (std::chrono::steady_clock::now() < deadline) {
            if (try_push(balance_a, balance_b, text)) {
                return true;
            }
            if (++spin_count < 64) {
                CPU_RELAX(); // Low-latency pause before yielding OS timeslice
            } else {
                std::this_thread::yield();
            }
        }
        return false; // Timed out: consumer is stalled or dead
    }
};

// Custom deleter for std::unique_ptr that unmaps shared memory instead of calling delete
struct ShmUnmapper {
    void operator()(SharedRingBuffer* ptr) const noexcept {
        if (ptr != nullptr) {
            // Note: SharedRingBuffer has trivial destructors, so no ~SharedRingBuffer() call needed.
            // If you ever add non-trivial members, call ptr->~SharedRingBuffer() before munmap
            // (only in the owner/cleanup process!).
            munmap(ptr, sizeof(SharedRingBuffer));
        }
    }
};

// Clean RAII handle alias
using ShmPtr = std::unique_ptr<SharedRingBuffer, ShmUnmapper>;



// Standard CRC32 calculation
inline uint32_t compute_crc32_simple(const MessagePayload& data) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(&data);
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < sizeof(MessagePayload); ++i) {
        crc ^= bytes[i];
        for (int j = 0; j < 8; ++j) {
            crc = (crc >> 1) ^ (0xEDB88320 & -(crc & 1));
        }
    }
    return ~crc;
}

inline bool is_process_alive(pid_t pid) {
    if (pid <= 0) return false;
    return (kill(pid, 0) == 0 || errno == EPERM);
}

inline ShmPtr open_or_create_shm(bool allow_create, bool& out_created) {
    out_created = false;
    int fd = -1;

    if (allow_create) {
        fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd >= 0) {
            out_created = true;
            if (ftruncate(fd, sizeof(SharedRingBuffer)) == -1) {
                perror("ftruncate");
                close(fd);
                shm_unlink(SHM_NAME);
                return nullptr;
            }
        } else if (errno != EEXIST) {
            perror("shm_open(O_CREAT|O_EXCL)");
            return nullptr;
        }
    }

    if (!out_created) {
        fd = shm_open(SHM_NAME, O_RDWR, 0666);
        if (fd == -1) {
            return nullptr;
        }
    }

    void* raw_ptr = mmap(nullptr, sizeof(SharedRingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);

    if (raw_ptr == MAP_FAILED) {
        perror("mmap");
        return nullptr;
    }

    // Wrap immediately in ShmPtr so any early error return automatically calls munmap()!
    ShmPtr ring(nullptr);

    if (out_created) {
        // Construct via placement new and transfer ownership to unique_ptr
        ring.reset(new (raw_ptr) SharedRingBuffer{});
        
        ring->magic = RING_MAGIC;
        ring->write_idx.store(0, std::memory_order_relaxed);
        ring->read_idx.store(0, std::memory_order_relaxed);
        ring->writer_pid.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < RING_CAPACITY; ++i) {
            ring->slots[i].seq.store(0, std::memory_order_relaxed);
        }
        ring->initialized.store(true, std::memory_order_release);
    } else {
        // Reinterpret existing mapped memory and wrap in unique_ptr
        ring.reset(std::launder(reinterpret_cast<SharedRingBuffer*>(raw_ptr)));

        int retries = 100;
        while (!ring->initialized.load(std::memory_order_acquire) && retries-- > 0) {
            usleep(1000);
        }
        if (ring->magic != RING_MAGIC) {
            std::cerr << "[Error] Invalid shared memory magic header!\n";
            // No manual munmap() needed here—returning nullptr destroys `ring` and runs ShmUnmapper!
            return nullptr;
        }
    }

    return ring;
}


// Automatically creates and initializes the segment if missing, or attaches to an existing one
inline SharedRingBuffer* open_or_create_shm_old(bool allow_create, bool& out_created) {
    out_created = false;
    int fd = -1;

    if (allow_create) {
        fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd >= 0) {
            out_created = true;
            if (ftruncate(fd, sizeof(SharedRingBuffer)) == -1) {
                perror("ftruncate");
                close(fd);
                shm_unlink(SHM_NAME);
                return nullptr;
            }
        } else if (errno != EEXIST) {
            perror("shm_open(O_CREAT|O_EXCL)");
            return nullptr;
        }
    }

    // Attach to existing segment if not newly created
    if (!out_created) {
        fd = shm_open(SHM_NAME, O_RDWR, 0666);
        if (fd == -1) {
            return nullptr;
        }
    }

    void* ptr = mmap(nullptr, sizeof(SharedRingBuffer), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);

    if (ptr == MAP_FAILED) {
        perror("mmap");
        return nullptr;
    }

    auto* ring = static_cast<SharedRingBuffer*>(ptr);

    if (out_created) {
    SharedRingBuffer* ring = nullptr;

    if (out_created) {
        // Construct the object in-place using placement new (zero-initializes all members safely)
        ring = new (ptr) SharedRingBuffer{};
        ring->magic = RING_MAGIC;
        ring->write_idx.store(0, std::memory_order_relaxed);
        ring->read_idx.store(0, std::memory_order_relaxed);
        ring->writer_pid.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < RING_CAPACITY; ++i) {
            ring->slots[i].seq.store(0, std::memory_order_relaxed);
        }
        // Publish initialization completion
        ring->initialized.store(true, std::memory_order_release);
    } else {
        // Reinterpret existing mapped memory
        ring = static_cast<SharedRingBuffer*>(ptr);
        
        // Wait briefly if another process is actively initializing a fresh segment
        int retries = 100;
        while (!ring->initialized.load(std::memory_order_acquire) && retries-- > 0) {
            usleep(1000);
        }
        if (ring->magic != RING_MAGIC) {
            std::cerr << "[Error] Invalid shared memory magic header!\n";
            munmap(ring, sizeof(SharedRingBuffer));
            return nullptr;
        }
    }

    } else {
        // Wait briefly if another process is actively initializing a fresh segment
        int retries = 100;
        while (!ring->initialized.load(std::memory_order_acquire) && retries-- > 0) {
            usleep(1000);
        }
        if (ring->magic != RING_MAGIC) {
            std::cerr << "[Error] Invalid shared memory magic header!\n";
            munmap(ring, sizeof(SharedRingBuffer));
            return nullptr;
        }
    }

    return ring;
}
