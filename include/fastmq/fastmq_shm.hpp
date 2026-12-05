#pragma once

#include <atomic>
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <cstdio>
#include <csignal>
#include <cerrno>
#include <chrono>
#include <thread>
#include <memory>
#include <new>
#include <type_traits>
#include <iostream>
#include <stdexcept>
#include <string>

#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

#if defined(__SSE4_2__)
    #include <nmmintrin.h>
#elif defined(__ARM_FEATURE_CRC32)
    #include <arm_acle.h>
#endif

#if defined(__x86_64__) || defined(_M_X64)
    #include <immintrin.h>
    #define FASTMQ_CPU_RELAX() _mm_pause()
#elif defined(__aarch64__)
    #define FASTMQ_CPU_RELAX() asm volatile("yield" ::: "memory")
#else
    #define FASTMQ_CPU_RELAX() std::this_thread::yield()
#endif

namespace fastmq {

constexpr uint32_t MAGIC_INLINE = 0x464D5131; // "FMQ1"
constexpr uint32_t MAGIC_ARENA  = 0x464D5132; // "FMQ2"

static_assert(std::atomic<uint64_t>::is_always_lock_free, "64-bit atomics must be lock-free");
static_assert(std::atomic<pid_t>::is_always_lock_free, "pid_t atomics must be lock-free");

// =============================================================================
// 1. UTILITIES: Hardware CRC32C & Process Liveness Check
// =============================================================================

// CRC32C (Castagnoli): init 0xFFFFFFFF, reflected polynomial 0x82F63B78, final xor 0xFFFFFFFF.
// The software version is the reference: byte by byte, it computes exactly what the hardware paths below compute
// (_mm_crc32_u64 / __crc32cd over little-endian 8-byte chunks are the same CRC over those 8 bytes in order, then
// the tail byte by byte), so builds with and without SSE4.2 / ARMv8 CRC agree on every checksum.
constexpr uint32_t CRC32C_POLY_REFLECTED = 0x82F63B78u;

template <typename Byte>
constexpr uint32_t crc32c_sw(const Byte* p, size_t len, uint32_t crc = 0xFFFFFFFFu) noexcept {
    for (size_t i = 0; i < len; ++i) {
        crc ^= static_cast<uint8_t>(p[i]);
        for (int j = 0; j < 8; ++j) {
            crc = (crc >> 1) ^ (CRC32C_POLY_REFLECTED & (0u - (crc & 1u)));
        }
    }
    return crc;  // not yet inverted
}

static_assert((~crc32c_sw("123456789", 9)) == 0xE3069283u, "CRC32C check value");

// CRC32C of `len` bytes, using the CPU's CRC32C instructions when the build has them.
inline uint32_t crc32c_bytes(const void* data, size_t len) noexcept {
    const auto* p8 = static_cast<const uint8_t*>(data);
#if defined(__SSE4_2__)
    uint64_t crc = 0xFFFFFFFF;
    while (len >= 8) {
        uint64_t chunk;
        std::memcpy(&chunk, p8, sizeof(uint64_t));  // unaligned-safe (compiles to 1 mov)
        crc = _mm_crc32_u64(crc, chunk);
        p8 += 8;
        len -= 8;
    }
    while (len > 0) {
        crc = _mm_crc32_u8(static_cast<uint32_t>(crc), *p8++);
        --len;
    }
    return static_cast<uint32_t>(~crc);
#elif defined(__ARM_FEATURE_CRC32)
    uint32_t crc = 0xFFFFFFFF;
    while (len >= 8) {
        uint64_t chunk;
        std::memcpy(&chunk, p8, sizeof(uint64_t));
        crc = __crc32cd(crc, chunk);
        p8 += 8;
        len -= 8;
    }
    while (len > 0) {
        crc = __crc32cb(crc, *p8++);
        --len;
    }
    return ~crc;
#else
    return ~crc32c_sw(p8, len);
#endif
}

template <typename T>
inline uint32_t compute_crc32(const T& data) noexcept {
    static_assert(std::is_trivially_copyable_v<T>, "CRC32 requires trivially copyable types");
    return crc32c_bytes(&data, sizeof(T));
}


inline bool is_process_alive(pid_t pid) noexcept {
    if (pid <= 0) return false;
    return (kill(pid, 0) == 0 || errno == EPERM);
}

// =============================================================================
// 2. SHARED RING SLOT TEMPLATE (No ODR conflicts, Cache-Line Aligned)
// =============================================================================
// A. uint32_t reserved
// B. alignas(16) PayloadT data
template <typename PayloadT>
struct alignas(64) RingSlot {
    static_assert(std::is_trivially_copyable_v<PayloadT>,
                  "Shared memory payload must be trivially copyable");

    std::atomic<uint64_t> seq; // Offset 0..7   (8 bytes)
    uint32_t checksum;         // Offset 8..11  (4 bytes)

    // A.
    uint32_t reserved;         // Offset 12..15 (4 bytes - prevents dead gap, aligns data to 16B)
    PayloadT data;             // Offset 16..   (16-byte aligned!)

    //B.
    // alignas(16) PayloadT data; // Compiler automatically inserts 4 bytes padding at offset 12..15

};

static_assert(offsetof(RingSlot<uint64_t>, data) == 16, "Payload must start at 16-byte offset");

// =============================================================================
// 3. MODE A: InlineRing<T, Capacity> (For Small Control/State Messages)
// =============================================================================

template <typename T, size_t Capacity = 16>
struct InlineRing {
    static_assert((Capacity & (Capacity - 1)) == 0 && Capacity >= 2, "Capacity must be a power of 2");
    static_assert(sizeof(RingSlot<T>) % 64 == 0, "RingSlot must align to 64-byte cache lines");

    uint32_t magic;
    std::atomic<bool> initialized;
    std::atomic<pid_t> writer_pid;

    alignas(64) std::atomic<uint64_t> write_idx;
    uint64_t cached_read_idx;

    alignas(64) std::atomic<uint64_t> read_idx;
    uint64_t cached_write_idx;  // consumer-private cache of write_idx (in read_idx's cache line, which had room)
    RingSlot<T> slots[Capacity];

    void init_header() noexcept {
        magic = MAGIC_INLINE;
        write_idx.store(0, std::memory_order_relaxed);
        cached_read_idx = 0;
        read_idx.store(0, std::memory_order_relaxed);
        cached_write_idx = 0;
        writer_pid.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < Capacity; ++i) {
            slots[i].seq.store(0, std::memory_order_relaxed);
        }
        initialized.store(true, std::memory_order_release);
    }

    bool verify_magic() const noexcept { return magic == MAGIC_INLINE; }

    // Non-blocking push with backpressure check
    bool try_push(const T& item) noexcept {
        const uint64_t w_idx = write_idx.load(std::memory_order_relaxed);
        if (w_idx - cached_read_idx >= Capacity) {
            cached_read_idx = read_idx.load(std::memory_order_acquire);
            if (w_idx - cached_read_idx >= Capacity) {
                return false; // Ring full
            }
        }

        RingSlot<T>& slot = slots[w_idx & (Capacity - 1)];
        slot.seq.store(w_idx * 2 + 1, std::memory_order_release); // Mark dirty
        slot.data = item;
        slot.checksum = compute_crc32(slot.data);
        slot.seq.store(w_idx * 2 + 2, std::memory_order_release); // Commit
        write_idx.store(w_idx + 1, std::memory_order_release);
        return true;
    }

    // Blocking push with spin + yield backpressure
    bool push(const T& item, std::chrono::milliseconds timeout = std::chrono::milliseconds(100)) noexcept {
        if (try_push(item)) return true;
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (uint32_t spins = 1;; ++spins) {
            if (try_push(item)) return true;
            if (spins < 64) FASTMQ_CPU_RELAX();
            else std::this_thread::yield();
            // the clock every 16 tries only (a try is a few loads while the ring stays full)
            if ((spins & 15) == 0 && std::chrono::steady_clock::now() >= deadline) return false;
        }
    }

    // Pop next committed message with CRC32 validation
    bool try_pop(T& out_item, bool* out_corrupted = nullptr) noexcept {
        if (out_corrupted) *out_corrupted = false;

        const uint64_t r_idx = read_idx.load(std::memory_order_relaxed);
        if (!has_committed(r_idx)) return false; // Empty

        RingSlot<T>& slot = slots[r_idx & (Capacity - 1)];
        if (slot.seq.load(std::memory_order_acquire) != r_idx * 2 + 2) {
            if (out_corrupted) *out_corrupted = true;
            return false;
        }

        T local_copy = slot.data;
        if (compute_crc32(local_copy) != slot.checksum) {
            if (out_corrupted) *out_corrupted = true;
            return false;
        }

        out_item = local_copy;
        read_idx.store(r_idx + 1, std::memory_order_release);
        return true;
    }

    // Consumer: anything unread (does not consume)
    bool has_unread() noexcept { return has_committed(read_idx.load(std::memory_order_relaxed)); }

    // Check if a crashed producer left an uncommitted write at write_idx
    bool has_torn_write() const noexcept {
        const uint64_t w_idx = write_idx.load(std::memory_order_acquire);
        const RingSlot<T>& slot = slots[w_idx & (Capacity - 1)];
        return slot.seq.load(std::memory_order_acquire) == (w_idx * 2 + 1);
    }

private:
    // Consumer: is slot r_idx committed (write_idx past it)? write_idx is reloaded (acquire) only when the cached
    // value says empty. A cached value is a past write_idx, so never ahead of the real one (write_idx only grows);
    // reading a slot past the cache is still ordered by the acquire load of its seq in try_pop.
    bool has_committed(uint64_t r_idx) noexcept {
        if (r_idx < cached_write_idx) return true;
        cached_write_idx = write_idx.load(std::memory_order_acquire);
        return r_idx < cached_write_idx;
    }
};

// =============================================================================
// 4. MODE B: ArenaRing<Capacity, ArenaBytes> (Zero-Copy Images & PointClouds)
// =============================================================================

struct FrameDescriptor {
    uint64_t arena_offset; // Relative byte offset from data_arena[0]
    uint32_t byte_length;
    uint32_t payload_type; // User-defined enum (e.g., 1=RGB8, 2=PointCloudXYZ)
    uint32_t width;
    uint32_t height;
    uint64_t timestamp_ns;
};

template <size_t Capacity = 16, size_t ArenaBytes = 64 * 1024 * 1024>
struct ArenaRing {
    static_assert((Capacity & (Capacity - 1)) == 0 && Capacity >= 2, "Capacity must be a power of 2");
    static_assert(sizeof(RingSlot<FrameDescriptor>) == 64, "Descriptor slot must be 64 bytes");

    uint32_t magic;
    std::atomic<bool> initialized;
    std::atomic<pid_t> writer_pid;

    alignas(64) std::atomic<uint64_t> write_idx;
    uint64_t cached_read_idx;
    uint64_t arena_write_cursor;

    alignas(64) std::atomic<uint64_t> read_idx;
    uint64_t cached_write_idx;  // consumer-private cache of write_idx (in read_idx's cache line, which had room)
    alignas(64) std::atomic<uint64_t> arena_read_cursor;

    RingSlot<FrameDescriptor> slots[Capacity];
    alignas(64) uint8_t data_arena[ArenaBytes];

    struct ClaimedFrame {
        RingSlot<FrameDescriptor>* slot;
        uint8_t* payload_ptr;
        uint64_t slot_idx;
    };

    void init_header() noexcept {
        magic = MAGIC_ARENA;
        write_idx.store(0, std::memory_order_relaxed);
        cached_read_idx = 0;
        arena_write_cursor = 0;
        read_idx.store(0, std::memory_order_relaxed);
        cached_write_idx = 0;
        arena_read_cursor.store(0, std::memory_order_relaxed);
        writer_pid.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < Capacity; ++i) {
            slots[i].seq.store(0, std::memory_order_relaxed);
        }
        initialized.store(true, std::memory_order_release);
    }

    bool verify_magic() const noexcept { return magic == MAGIC_ARENA; }

    // Step 1 (Producer): Claim zero-copy buffer directly in shared data_arena
    bool try_claim(size_t required_bytes, ClaimedFrame& out_claim) noexcept {
        if (required_bytes == 0 || required_bytes > ArenaBytes / 2) return false;

        const uint64_t w_idx = write_idx.load(std::memory_order_relaxed);
        // The arena's free space depends on where the oldest unread frame starts, so read read_idx fresh here (not
        // the cached copy): a stale value only makes the check more conservative.
        const uint64_t r_idx = read_idx.load(std::memory_order_acquire);
        cached_read_idx = r_idx;
        if (w_idx - r_idx >= Capacity) return false;

        // All bounds are checked by subtraction: the cursors live in shared memory and may be garbage after a
        // takeover of a corrupt segment, so `a + b` could overflow.
        const auto fits = [](uint64_t off, uint64_t len, uint64_t end) noexcept { return off <= end && len <= end - off; };
        uint64_t w = arena_write_cursor;
        if (w >= ArenaBytes) w = 0;  // corrupt, or exactly at the end
        uint64_t offset;
        if (r_idx == w_idx) {
            // Nothing unread: the whole arena is free.
            offset = fits(w, required_bytes, ArenaBytes) ? w : 0;
        } else {
            // Unread frames occupy [s, w) going forward from the oldest one's start s (wrapping at the end).
            // s == w with unread frames means the arena is completely full.
            const uint64_t s = slots[r_idx & (Capacity - 1)].data.arena_offset;
            if (s >= ArenaBytes) return false;  // corrupt descriptor: refuse rather than write anywhere
            if (s < w) {
                if (fits(w, required_bytes, ArenaBytes)) offset = w;
                else if (required_bytes <= s) offset = 0;
                else return false;  // Arena full (backpressure)
            } else {
                if (fits(w, required_bytes, s)) offset = w;  // s == w: full (required_bytes > 0)
                else return false;  // Arena full (backpressure)
            }
        }
auto & slot = slots[w_idx & (Capacity - 1)];
slot.seq.store(w_idx * 2 + 1, std::memory_order_release); // Mark dirty
slot.data.arena_offset = offset;
slot.data.byte_length = static_cast<uint32_t>(required_bytes);
out_claim = ClaimedFrame{&slot, &data_arena[offset], w_idx};
return true;
}
// Step 2 (Producer): Commit descriptor & advance cursors (64-byte SIMD aligned)
void publish(const ClaimedFrame& claim, uint32_t type, uint32_t width, uint32_t height, uint64_t ts_ns) noexcept {
claim.slot->data.payload_type = type;
claim.slot->data.width = width;
claim.slot->data.height = height;
claim.slot->data.timestamp_ns = ts_ns;
claim.slot->checksum = compute_crc32(claim.slot->data);
const uint64_t next_offset = (claim.slot->data.arena_offset + claim.slot->data.byte_length + 63) & ~63ULL;
arena_write_cursor = (next_offset >= ArenaBytes) ? 0 : next_offset;
claim.slot->seq.store(claim.slot_idx * 2 + 2, std::memory_order_release);
write_idx.store(claim.slot_idx + 1, std::memory_order_release);
}
// Step 1 (Consumer): Zero-copy read pointer into data_arena
bool try_read(FrameDescriptor& out_desc, const uint8_t*& out_data_ptr, bool* out_corrupted = nullptr) noexcept {
if (out_corrupted) *out_corrupted = false;
const uint64_t r_idx = read_idx.load(std::memory_order_relaxed);
if (!has_committed(r_idx)) return false;
auto& slot = slots[r_idx & (Capacity - 1)];
if (slot.seq.load(std::memory_order_acquire) != r_idx * 2 + 2) {
if (out_corrupted) *out_corrupted = true;
return false;
}
if (compute_crc32(slot.data) != slot.checksum || slot.data.arena_offset > ArenaBytes ||
slot.data.byte_length > ArenaBytes - slot.data.arena_offset) {  // no overflow: offset and length are untrusted
if (out_corrupted) *out_corrupted = true;
return false;
}
out_desc = slot.data;
out_data_ptr = &data_arena[slot.data.arena_offset];
return true;
}
// Step 2 (Consumer): Release frame & reclaim arena space
void release_read(const FrameDescriptor& consumed_desc) noexcept {
const uint64_t r_idx = read_idx.load(std::memory_order_relaxed);
const uint64_t next_r_cursor = (consumed_desc.arena_offset + consumed_desc.byte_length + 63) & ~63ULL;
arena_read_cursor.store(next_r_cursor, std::memory_order_release);
read_idx.store(r_idx + 1, std::memory_order_release);
}
bool has_torn_write() const noexcept {
const uint64_t w_idx = write_idx.load(std::memory_order_acquire);
const auto& slot = slots[w_idx & (Capacity - 1)];
return slot.seq.load(std::memory_order_acquire) == (w_idx * 2 + 1);
}
// Consumer: anything unread (does not consume)
bool has_unread() noexcept { return has_committed(read_idx.load(std::memory_order_relaxed)); }

private:
// Consumer: as InlineRing::has_committed (write_idx reloaded only when the cache says empty)
bool has_committed(uint64_t r_idx) noexcept {
if (r_idx < cached_write_idx) return true;
cached_write_idx = write_idx.load(std::memory_order_acquire);
return r_idx < cached_write_idx;
}
};
// =============================================================================
// 5. RAII HANDLE & AUTOMATIC SEGMENT CREATION / ATTACHMENT
// =============================================================================

template <typename RingT>
struct ShmUnmapper {
    void operator()(RingT* ptr) const noexcept {
        if (ptr != nullptr) {
            munmap(ptr, sizeof(RingT));
        }
    }
};

template <typename RingT>
using ShmPtr = std::unique_ptr<RingT, ShmUnmapper<RingT>>;

// The segment exists but its creator has not finished initialising it (or died doing so): not attached yet.
struct SegmentNotReady : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Segments are created 0600 (owner read/write only), and an existing segment is used only if it belongs to this
// process's effective user: another user's segment (or one left 0666 by an older build) would let that user read
// and forge every message. A segment owned by another user throws std::runtime_error, as does permission denied.
//
// Returns nullptr when the segment does not exist (allow_create false) or cannot be mapped. A segment that exists
// but stays uninitialised for ~100 ms returns nullptr and sets *out_not_ready (if given); one with a wrong magic
// returns nullptr with an error message.
template <typename RingT>
inline ShmPtr<RingT> open_or_create_shm(const char* shm_name, bool allow_create, bool& out_created,
                                        bool* out_not_ready = nullptr) {
    out_created = false;
    if (out_not_ready) *out_not_ready = false;
    int fd = -1;

    if (allow_create) {
        fd = shm_open(shm_name, O_CREAT | O_EXCL | O_RDWR, 0600);
        if (fd >= 0) {
            out_created = true;
            if (ftruncate(fd, sizeof(RingT)) == -1) {
                perror("ftruncate");
                close(fd);
                shm_unlink(shm_name);
                return nullptr;
            }
        } else if (errno != EEXIST) {
            perror("shm_open(O_CREAT|O_EXCL)");
            return nullptr;
        }
    }

    if (!out_created) {
        fd = shm_open(shm_name, O_RDWR, 0);
        if (fd == -1) {
            if (errno == EACCES) {
                throw std::runtime_error(std::string("[fastmq] Permission denied opening shared memory ") + shm_name +
                                         ": it belongs to another user (segments are private to their owner)");
            }
            return nullptr;
        }
        struct stat st {};
        if (fstat(fd, &st) == -1) {
            perror("fstat");
            close(fd);
            return nullptr;
        }
        if (st.st_uid != geteuid()) {
            close(fd);
            throw std::runtime_error(std::string("[fastmq] Refusing shared memory ") + shm_name + " owned by uid " +
                                     std::to_string(st.st_uid) + " (this process runs as uid " +
                                     std::to_string(geteuid()) + "): only the owner's segments are used");
        }
    }

    void* raw_ptr = mmap(nullptr, sizeof(RingT), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);

    if (raw_ptr == MAP_FAILED) {
        perror("mmap");
        return nullptr;
    }

    ShmPtr<RingT> ring(nullptr);

    if (out_created) {
        // Default-initialise only (no `{}`): a fresh segment from ftruncate is already zero, and value-initialising
        // would touch every page of the arena (~150 ms for 256 MB), longer than a subscriber waits for `initialized`.
        ring.reset(new (raw_ptr) RingT);
        ring->init_header();
    } else {
        ring.reset(std::launder(reinterpret_cast<RingT*>(raw_ptr)));
        int retries = 100;
        while (!ring->initialized.load(std::memory_order_acquire) && retries-- > 0) {
            usleep(1000);
        }
        if (!ring->initialized.load(std::memory_order_acquire)) {
            if (out_not_ready) *out_not_ready = true;
            return nullptr;  // still being created (or its creator died before finishing)
        }
        if (!ring->verify_magic()) {
            std::cerr << "[fastmq] Error: Invalid shared memory magic header on " << shm_name << "\n";
            return nullptr;
        }
    }

    return ring;
}

// Makes this process the ring's single writer, atomically: two publishers starting together cannot both win.
// Refused (std::runtime_error) while another live process owns it, and also when this process already does (a second
// publisher object for the same topic in one process would race the first one's unsynchronised write path).
// A dead owner's ring is taken over (pid 0: no owner).
template <typename RingT>
inline void claim_writer(RingT& ring, const std::string& topic) {
    const pid_t me = getpid();
    pid_t prev = ring.writer_pid.load(std::memory_order_acquire);
    for (;;) {
        if (prev == me) {
            throw std::runtime_error("[fastmq] This process already has a publisher on topic: " + topic +
                                     " (one publisher per topic)");
        }
        if (prev != 0 && is_process_alive(prev)) {
            throw std::runtime_error("[fastmq] Active publisher PID " + std::to_string(prev) +
                                     " already owns topic: " + topic);
        }
        if (ring.writer_pid.compare_exchange_strong(prev, me, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        // lost a race: `prev` is the new owner, check it again
    }
}

} // namespace fastmq