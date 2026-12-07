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
#include <poll.h>
#include <sys/syscall.h>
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
// An InlineRing in broadcast mode (many subscribers): the same layout as MAGIC_INLINE; the publisher overwrites the
// oldest slot instead of waiting, and every subscriber reads with its own cursor (InlineRing::try_read).
constexpr uint32_t MAGIC_INLINE_BCAST = 0x464D5133; // "FMQ3"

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

#if defined(__SSE4_2__)
namespace detail {

// The CRC register is linear over GF(2): CRC(s, A||B) = shift(CRC(s, A), |B|) ^ CRC(0, B), where shift(c, n) is c
// followed by n zero bytes. crc32c_3way computes three CRCs of adjacent blocks at once (independent chains keep the
// CRC32 unit busy: one instruction issues per cycle, each takes 3) and joins them with that shift, for a fixed block
// size: a 32x32 GF(2) matrix (the zero-byte operator to the power n), applied byte-wise through four 256-entry tables
// (zlib's crc32_combine; Mark Adler's crc32c.c). The tables are built at compile time.
struct Crc32cShift {
    uint32_t t[4][256];
    uint32_t operator()(uint32_t crc) const noexcept {
        return t[0][crc & 0xFF] ^ t[1][(crc >> 8) & 0xFF] ^ t[2][(crc >> 16) & 0xFF] ^ t[3][crc >> 24];
    }
};

constexpr uint32_t gf2_times(const uint32_t (&mat)[32], uint32_t vec) noexcept {
    uint32_t sum = 0;
    for (int i = 0; vec != 0; ++i, vec >>= 1) {
        if (vec & 1u) sum ^= mat[i];
    }
    return sum;
}

constexpr Crc32cShift make_crc32c_shift(size_t zero_bytes) noexcept {
    uint32_t op[32] = {};   // one zero byte: column i is the register 1 << i after it
    uint32_t acc[32] = {};  // the identity, then op^zero_bytes
    for (int i = 0; i < 32; ++i) {
        uint32_t v = 1u << i;
        for (int j = 0; j < 8; ++j) v = (v >> 1) ^ (CRC32C_POLY_REFLECTED & (0u - (v & 1u)));
        op[i] = v;
        acc[i] = 1u << i;
    }
    for (size_t n = zero_bytes; n != 0; n >>= 1) {  // powers of one operator commute: square-and-multiply
        uint32_t tmp[32] = {};
        if (n & 1u) {
            for (int i = 0; i < 32; ++i) tmp[i] = gf2_times(op, acc[i]);
            for (int i = 0; i < 32; ++i) acc[i] = tmp[i];
        }
        for (int i = 0; i < 32; ++i) tmp[i] = gf2_times(op, op[i]);
        for (int i = 0; i < 32; ++i) op[i] = tmp[i];
    }
    Crc32cShift out{};
    for (int k = 0; k < 4; ++k) {
        for (uint32_t b = 0; b < 256; ++b) out.t[k][b] = gf2_times(acc, b << (8 * k));
    }
    return out;
}

constexpr size_t CRC32C_LONG = 8192;   // block of the 3-way loop for big buffers (3 x 8 KB per round)
constexpr size_t CRC32C_SHORT = 256;   // and for the rest (3 x 256 B per round)
inline constexpr Crc32cShift crc32c_shift_long = make_crc32c_shift(CRC32C_LONG);
inline constexpr Crc32cShift crc32c_shift_short = make_crc32c_shift(CRC32C_SHORT);

inline uint64_t crc32c_load64(const uint8_t* p) noexcept {
    uint64_t v;
    std::memcpy(&v, p, sizeof v);  // unaligned-safe (compiles to 1 mov)
    return v;
}

// three blocks of `block` bytes per round while 3 * block bytes are left; returns the register (not inverted)
inline uint32_t crc32c_3way_rounds(uint32_t crc, const uint8_t*& p, size_t& len, size_t block,
                                   const Crc32cShift& shift) noexcept {
    while (len >= 3 * block) {
        uint64_t c0 = crc, c1 = 0, c2 = 0;
        for (const uint8_t* end = p + block; p < end; p += 8) {
            c0 = _mm_crc32_u64(c0, crc32c_load64(p));
            c1 = _mm_crc32_u64(c1, crc32c_load64(p + block));
            c2 = _mm_crc32_u64(c2, crc32c_load64(p + 2 * block));
        }
        crc = shift(static_cast<uint32_t>(c0)) ^ static_cast<uint32_t>(c1);
        crc = shift(crc) ^ static_cast<uint32_t>(c2);
        p += 2 * block;
        len -= 3 * block;
    }
    return crc;
}

}  // namespace detail

// From this many bytes (one 3 x 256 B round) the 3-way loop is used: on an i7-8700K it measured
// 1.5x faster at 768 B and 2.8x at 64 KB than one chain (~12 GB/s -> ~33 GB/s); below, one chain is as fast.
constexpr size_t CRC32C_3WAY_MIN = 3 * detail::CRC32C_SHORT;
#endif

// CRC32C of `len` bytes, using the CPU's CRC32C instructions when the build has them.
inline uint32_t crc32c_bytes(const void* data, size_t len) noexcept {
    const auto* p8 = static_cast<const uint8_t*>(data);
#if defined(__SSE4_2__)
    uint32_t crc32 = 0xFFFFFFFFu;
    if (len >= CRC32C_3WAY_MIN) {
        crc32 = detail::crc32c_3way_rounds(crc32, p8, len, detail::CRC32C_LONG, detail::crc32c_shift_long);
        crc32 = detail::crc32c_3way_rounds(crc32, p8, len, detail::CRC32C_SHORT, detail::crc32c_shift_short);
    }
    uint64_t crc = crc32;
    while (len >= 8) {
        crc = _mm_crc32_u64(crc, detail::crc32c_load64(p8));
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

// The start time of process `pid` (Linux: field 22 `starttime` of /proc/<pid>/stat, clock ticks since boot).
// With the pid it names one process for good: a pid is reused, a (pid, start time) pair is not. False if it cannot be
// read (no /proc, or no such process in this PID namespace).
inline bool process_start_time(pid_t pid, uint64_t& out) noexcept {
    if (pid <= 0) return false;
    char path[32];
    std::snprintf(path, sizeof path, "/proc/%d/stat", static_cast<int>(pid));
    const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    char buf[1024];  // pid (comm) + ~50 numeric fields: comm is at most 64 bytes, the rest well under 1 KB
    size_t n = 0;
    for (;;) {
        const ssize_t r = ::read(fd, buf + n, sizeof buf - 1 - n);
        if (r > 0 && (n += static_cast<size_t>(r)) < sizeof buf - 1) continue;
        if (r < 0 && errno == EINTR) continue;
        break;
    }
    ::close(fd);
    buf[n] = '\0';
    // comm (field 2) may contain spaces and parentheses: the fields after it start after the LAST ')'
    const char* p = nullptr;
    for (size_t i = n; i-- > 0;) {
        if (buf[i] == ')') { p = buf + i + 1; break; }
    }
    if (p == nullptr) return false;
    // p is at " S ppid ...": field 3 (state) is the first after ')', so starttime (22) is the 20th
    for (int field = 3; field < 22; ++field) {
        while (*p == ' ') ++p;
        if (*p == '\0') return false;
        while (*p != ' ' && *p != '\0') ++p;
    }
    while (*p == ' ') ++p;
    if (*p < '0' || *p > '9') return false;
    uint64_t v = 0;
    for (; *p >= '0' && *p <= '9'; ++p) v = v * 10 + static_cast<uint64_t>(*p - '0');
    out = v;
    return true;
}

// Is the ring's writer `pid` (as read from ring.writer_pid) still the process that claimed it?
// kill(pid, 0) alone is not enough: a crashed writer's pid can be reused by an unrelated process (the topic would look
// owned forever, and takeover blocked). claim_writer records the owner's start time next to the pid, tagged with that
// pid (writer_start_pid), so the pair names one process:
//  - not running (kill fails with ESRCH): dead;
//  - no start time recorded for this pid (a writer built before the start time existed, the instant between the claim
//    and the record, or no /proc): the pid check alone, as before;
//  - recorded: alive only if the process with that pid now has the same start time. A mismatch counts only if a second
//    read of the record still shows it, so a reader racing the record's update never takes a live writer for dead.
template <typename RingT>
inline bool is_writer_alive(const RingT& ring, pid_t pid) noexcept {
    if (!is_process_alive(pid)) return false;
    for (int attempt = 0; attempt < 2; ++attempt) {
        if (ring.writer_start_pid.load(std::memory_order_acquire) != pid) return true;  // nothing recorded for it
        const uint64_t recorded = ring.writer_start_time.load(std::memory_order_acquire);
        uint64_t now = 0;
        if (!process_start_time(pid, now)) return true;  // no /proc (or gone this instant): the pid check stands
        if (now == recorded) return true;
        if (ring.writer_pid.load(std::memory_order_acquire) != pid) return false;  // `pid` is no longer the writer
    }
    return false;  // the pid's process is not the one that claimed the ring (a reused pid)
}

// Is the ring's current writer alive? (0: no writer.) Re-reads writer_pid if it changed hands during the check.
template <typename RingT>
inline bool is_writer_alive(const RingT& ring) noexcept {
    pid_t pid = ring.writer_pid.load(std::memory_order_acquire);
    for (int attempt = 0;; ++attempt) {
        const bool alive = is_writer_alive(ring, pid);
        const pid_t again = ring.writer_pid.load(std::memory_order_acquire);
        if (alive || again == pid || attempt == 2) return alive;
        pid = again;
    }
}

// is_writer_alive for a reader that asks often (every loop): the full check reads /proc/<pid>/stat, about 7 us. Once
// the current writer has been verified, it is held by a pidfd (Linux 5.3+): then a check is two atomic loads and a
// poll(), well under a microsecond, and a reused pid cannot fool it (the pidfd is the process, not the number). It
// verifies again when the segment names another writer or start time, and without pidfds does the full check each
// time. Not thread-safe: one per subscriber.
class WriterWatch {
public:
    WriterWatch() = default;
    WriterWatch(const WriterWatch&) noexcept {}  // a copy starts unverified
    WriterWatch& operator=(const WriterWatch&) noexcept { reset(); return *this; }
    ~WriterWatch() { reset(); }

    template <typename RingT>
    bool alive(const RingT& ring) noexcept {
        const pid_t pid = ring.writer_pid.load(std::memory_order_acquire);
        if (pid <= 0) return false;
        const pid_t rec_pid = ring.writer_start_pid.load(std::memory_order_acquire);
        const uint64_t rec = ring.writer_start_time.load(std::memory_order_acquire);
        if (fd_ >= 0 && pid == pid_ && rec_pid == pid && rec == start_) {
            struct pollfd p{fd_, POLLIN, 0};
            const int r = ::poll(&p, 1, 0);
            if (r == 0) return true;               // still running
            if (r > 0) return false;               // exited (readable: the process is gone, whatever has its pid now)
        }
        reset();
        if (rec_pid != pid) return is_writer_alive(ring);  // no start time for this writer: the plain check
#if defined(__linux__) && defined(SYS_pidfd_open)
        // the pidfd first, then the start time: if the pidfd's process is still running after the read, the /proc
        // entry read was that process's, so the pidfd is the writer the segment recorded
        const int fd = static_cast<int>(::syscall(SYS_pidfd_open, pid, 0));
        if (fd >= 0) {
            uint64_t now = 0;
            struct pollfd p{fd, POLLIN, 0};
            if (process_start_time(pid, now) && now == rec && ::poll(&p, 1, 0) == 0 &&
                ring.writer_pid.load(std::memory_order_acquire) == pid) {
                fd_ = fd; pid_ = pid; start_ = rec;
                return true;
            }
            ::close(fd);
        }
#endif
        return is_writer_alive(ring);
    }

private:
    void reset() noexcept {
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
        pid_ = 0;
        start_ = 0;
    }
    int fd_ = -1;
    pid_t pid_ = 0;
    uint64_t start_ = 0;
};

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
    // The writer's process start time (see is_writer_alive), and the pid it belongs to: written by claim_writer after
    // it wins writer_pid. In the header's padding (offsets 12 and 16): the layout and size are those of builds without
    // them, which leave them zero (no start time recorded) and ignore them.
    std::atomic<pid_t> writer_start_pid;
    std::atomic<uint64_t> writer_start_time;

    alignas(64) std::atomic<uint64_t> write_idx;
    uint64_t cached_read_idx;

    alignas(64) std::atomic<uint64_t> read_idx;
    uint64_t cached_write_idx;  // consumer-private cache of write_idx (in read_idx's cache line, which had room)
    RingSlot<T> slots[Capacity];

    void init_header(bool broadcast = false) noexcept {
        magic = broadcast ? MAGIC_INLINE_BCAST : MAGIC_INLINE;
        write_idx.store(0, std::memory_order_relaxed);
        cached_read_idx = 0;
        read_idx.store(0, std::memory_order_relaxed);
        cached_write_idx = 0;
        writer_pid.store(0, std::memory_order_relaxed);
        writer_start_pid.store(0, std::memory_order_relaxed);
        writer_start_time.store(0, std::memory_order_relaxed);
        for (size_t i = 0; i < Capacity; ++i) {
            slots[i].seq.store(0, std::memory_order_relaxed);
        }
        initialized.store(true, std::memory_order_release);
    }

    bool verify_magic() const noexcept { return magic == MAGIC_INLINE || magic == MAGIC_INLINE_BCAST; }

    // The ring's mode: queue (one subscriber, the publisher waits while it is full) or broadcast (any number of
    // subscribers, each with its own cursor; the publisher never waits). The writer may switch it (set_broadcast), so
    // readers load it each time (it shares the header's cache line, which stays in their cache).
    bool broadcast() const noexcept { return __atomic_load_n(&magic, __ATOMIC_ACQUIRE) == MAGIC_INLINE_BCAST; }

    // The writer only (claim_writer won): switch the mode of a segment an earlier publisher made. Into queue mode the
    // shared read index jumps to the newest message (what broadcast readers left behind is not a backlog).
    void set_broadcast(bool on) noexcept {
        if (!on) {
            const uint64_t w = write_idx.load(std::memory_order_acquire);
            read_idx.store(w, std::memory_order_release);
            cached_read_idx = w;
        }
        __atomic_store_n(&magic, on ? MAGIC_INLINE_BCAST : MAGIC_INLINE, __ATOMIC_RELEASE);
    }

    // Non-blocking push. Queue mode (overwrite false): false while the ring is full (backpressure). Broadcast mode
    // (overwrite true): never full, the oldest slot is overwritten; a subscriber that falls Capacity behind skips
    // ahead and counts what it missed.
    bool try_push(const T& item, bool overwrite = false) noexcept {
        const uint64_t w_idx = write_idx.load(std::memory_order_relaxed);
        if (!overwrite && w_idx - cached_read_idx >= Capacity) {
            cached_read_idx = read_idx.load(std::memory_order_acquire);
            if (w_idx - cached_read_idx >= Capacity) {
                return false; // Ring full
            }
        }

        RingSlot<T>& slot = slots[w_idx & (Capacity - 1)];
        slot.seq.store(w_idx * 2 + 1, std::memory_order_relaxed); // Mark dirty
        // The data writes must not move before the dirty mark: a broadcast reader may be copying this slot (an older
        // message) and checks the mark again after its copy (seqlock). On x86 this is a compiler barrier only.
        std::atomic_thread_fence(std::memory_order_release);
        slot.data = item;
        slot.checksum = compute_crc32(slot.data);
        slot.seq.store(w_idx * 2 + 2, std::memory_order_release); // Commit
        write_idx.store(w_idx + 1, std::memory_order_release);
        return true;
    }

    // Blocking push with spin + yield backpressure
    bool push(const T& item, std::chrono::milliseconds timeout = std::chrono::milliseconds(100),
              bool overwrite = false) noexcept {
        if (try_push(item, overwrite)) return true;
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (uint32_t spins = 1;; ++spins) {
            if (try_push(item, overwrite)) return true;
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

    // Broadcast mode, a subscriber's read with its own cursor (in its process; the ring is not written). The next
    // message at or after `cursor`: a cursor more than Capacity behind skips to the oldest message still in the ring,
    // and a slot overwritten while it was copied is skipped too; both add to `dropped`. A slot whose sequence is
    // behind its index (not written as this index) or whose checksum fails sets *out_corrupted and is skipped.
    bool try_read(uint64_t& cursor, T& out_item, uint64_t& dropped, bool* out_corrupted = nullptr) noexcept {
        if (out_corrupted) *out_corrupted = false;
        for (;;) {
            const uint64_t w = write_idx.load(std::memory_order_acquire);
            if (cursor > w) cursor = w;  // write_idx only grows; a garbage cursor must not read unwritten slots
            if (cursor == w) return false;
            if (w - cursor > Capacity) {
                dropped += w - Capacity - cursor;
                cursor = w - Capacity;
            }
            RingSlot<T>& slot = slots[cursor & (Capacity - 1)];
            const uint64_t expect = cursor * 2 + 2;
            const uint64_t s1 = slot.seq.load(std::memory_order_acquire);
            if (s1 != expect) {
                ++cursor;
                if (s1 > expect) {  // overwritten by a later message (or being overwritten): lapped
                    ++dropped;
                    continue;
                }
                if (out_corrupted) *out_corrupted = true;
                return false;
            }
            T local_copy = slot.data;
            const uint32_t checksum = slot.checksum;
            std::atomic_thread_fence(std::memory_order_acquire);
            if (slot.seq.load(std::memory_order_relaxed) != s1) {  // overwritten while copying
                ++cursor;
                ++dropped;
                continue;
            }
            ++cursor;
            if (compute_crc32(local_copy) != checksum) {
                if (out_corrupted) *out_corrupted = true;
                return false;
            }
            out_item = local_copy;
            return true;
        }
    }

    // Broadcast mode: anything at or after `cursor`
    bool has_unread_from(uint64_t cursor) const noexcept { return cursor < write_idx.load(std::memory_order_acquire); }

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
    // The writer's process start time (see is_writer_alive), and the pid it belongs to: written by claim_writer after
    // it wins writer_pid. In the header's padding (offsets 12 and 16): the layout and size are those of builds without
    // them, which leave them zero (no start time recorded) and ignore them.
    std::atomic<pid_t> writer_start_pid;
    std::atomic<uint64_t> writer_start_time;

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

    void init_header(bool /*broadcast: inline rings only*/ = false) noexcept {
        magic = MAGIC_ARENA;
        write_idx.store(0, std::memory_order_relaxed);
        cached_read_idx = 0;
        arena_write_cursor = 0;
        read_idx.store(0, std::memory_order_relaxed);
        cached_write_idx = 0;
        arena_read_cursor.store(0, std::memory_order_relaxed);
        writer_pid.store(0, std::memory_order_relaxed);
        writer_start_pid.store(0, std::memory_order_relaxed);
        writer_start_time.store(0, std::memory_order_relaxed);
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
                                        bool* out_not_ready = nullptr, bool broadcast = false) {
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
        ring->init_header(broadcast);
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
// A dead owner's ring is taken over (pid 0: no owner), also one whose pid now belongs to another process (is_writer_alive).
// After winning writer_pid, the owner records its start time: the tag writer_start_pid is cleared first, so a reader in
// between sees "nothing recorded" (the pid check alone) rather than an old owner's start time under the new pid.
template <typename RingT>
inline void claim_writer(RingT& ring, const std::string& topic) {
    const pid_t me = getpid();
    uint64_t my_start = 0;
    const bool have_start = process_start_time(me, my_start);
    pid_t prev = ring.writer_pid.load(std::memory_order_acquire);
    for (;;) {
        if (prev == me) {
            // Ours, or a dead process's that had our pid: its recorded start time tells them apart.
            const bool stale = have_start && ring.writer_start_pid.load(std::memory_order_acquire) == me &&
                               ring.writer_start_time.load(std::memory_order_acquire) != my_start;
            if (!stale) {
                throw std::runtime_error("[fastmq] This process already has a publisher on topic: " + topic +
                                         " (one publisher per topic)");
            }
            // release the dead one's record (me -> 0), then claim it like any free ring
            ring.writer_start_pid.store(0, std::memory_order_release);
            if (ring.writer_pid.compare_exchange_strong(prev, 0, std::memory_order_acq_rel, std::memory_order_acquire)) {
                prev = 0;
            }
            continue;
        }
        if (prev != 0 && is_writer_alive(ring, prev)) {
            throw std::runtime_error("[fastmq] Active publisher PID " + std::to_string(prev) +
                                     " already owns topic: " + topic);
        }
        if (ring.writer_pid.compare_exchange_strong(prev, me, std::memory_order_acq_rel, std::memory_order_acquire)) {
            ring.writer_start_pid.store(0, std::memory_order_release);  // the old owner's record is not ours
            if (have_start) {
                ring.writer_start_time.store(my_start, std::memory_order_release);
                ring.writer_start_pid.store(me, std::memory_order_release);  // publishes the start time with it
            }
            return;
        }
        // lost a race: `prev` is the new owner, check it again
    }
}

// The header layout is shared with other builds (and the Python binding checks segment sizes): the start-time fields
// sit in padding, every other offset and the size stay as they were.
namespace layout_check {
struct Msg64 { uint8_t b[64]; };
using I = InlineRing<Msg64, 16>;
using A = ArenaRing<16, 4096>;
static_assert(offsetof(I, writer_pid) == 8 && offsetof(I, writer_start_pid) == 12 &&
              offsetof(I, writer_start_time) == 16 && offsetof(I, write_idx) == 64 &&
              offsetof(I, cached_read_idx) == 72 && offsetof(I, read_idx) == 128 &&
              offsetof(I, cached_write_idx) == 136 && offsetof(I, slots) == 192 &&
              sizeof(I) == 192 + 16 * sizeof(RingSlot<Msg64>), "InlineRing header layout changed");
static_assert(offsetof(A, writer_pid) == 8 && offsetof(A, writer_start_pid) == 12 &&
              offsetof(A, writer_start_time) == 16 && offsetof(A, write_idx) == 64 &&
              offsetof(A, cached_read_idx) == 72 && offsetof(A, arena_write_cursor) == 80 &&
              offsetof(A, read_idx) == 128 && offsetof(A, cached_write_idx) == 136 &&
              offsetof(A, arena_read_cursor) == 192 && offsetof(A, slots) == 256 &&
              offsetof(A, data_arena) == 256 + 16 * 64 && sizeof(A) == 256 + 16 * 64 + 4096,
              "ArenaRing header layout changed");
}  // namespace layout_check

} // namespace fastmq