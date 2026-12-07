// Python binding for fastmq (pybind11): module fastmq._fastmq, wrapped by python/fastmq/__init__.py.
//
// The C++ queues are templates (the message type and the sizes are compile-time), Python's are chosen at run time:
// each supported instantiation sits behind a small virtual interface and a factory picks it from the arguments.
//   Publisher / Subscriber            InlineRing<Blob<max_size>, capacity>  (small messages, copied)
//   ArenaPublisher / ArenaSubscriber  ArenaRing<capacity, arena_bytes>       (large frames, zero-copy possible)
// Before attaching to an existing segment its size is checked against the one asked for: the core maps
// sizeof(Ring) bytes without checking, so a mismatch (different sizes than the publisher's, or a stale segment)
// would read past the end of the file (SIGBUS) instead of failing.
// Blocking calls release the GIL.
//
// Thread safety: each Python object (Publisher, Subscriber, ArenaPublisher, ArenaSubscriber) has a lock held around
// its native work, so one object may be used from several threads (the calls on it are serialised). The GIL is always
// released before the lock is taken, never the other way round, so a thread holding a lock never waits for a thread
// that holds the GIL while waiting for that lock. receive_into's callback takes the GIL back inside the locked region
// (lock, then GIL: the same order); a callback that calls back into its own subscriber raises RuntimeError rather than
// deadlocking. receive() does the same to build its bytes straight from the message (Locked::take_gil): one copy.

#include <pybind11/pybind11.h>
#include <pybind11/stl.h>  // std::optional -> None

#include <fastmq/fastmq.hpp>
#include <fastmq/fastmq_blob.hpp>

#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace py = pybind11;
using namespace std::chrono;

namespace {

// ---- helpers ----------------------------------------------------------------------------------------------------

struct CorruptedError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

std::string shm_name(const std::string& topic) {
    if (topic.empty()) throw std::invalid_argument("fastmq: empty topic");
    if (topic.find('/', 1) != std::string::npos) throw std::invalid_argument("fastmq: a topic has no '/' after the first: " + topic);
    return topic[0] == '/' ? topic : "/" + topic;
}

// A binding object's lock: a mutex that knows its holder, so a re-entrant call (receive_into's callback calling its
// own subscriber) raises instead of deadlocking. Taken through Locked (GIL released first).
class ObjLock {
public:
    void lock() {
        if (mine()) throw std::runtime_error("fastmq: re-entrant call on the same object (from its receive_into callback?)");
        m_.lock();
        holder_.store(std::this_thread::get_id(), std::memory_order_relaxed);
    }
    void unlock() {
        holder_.store(std::thread::id(), std::memory_order_relaxed);
        m_.unlock();
    }
    bool try_lock() {
        if (!m_.try_lock()) return false;
        holder_.store(std::this_thread::get_id(), std::memory_order_relaxed);
        return true;
    }
    bool mine() const { return holder_.load(std::memory_order_relaxed) == std::this_thread::get_id(); }

private:
    std::mutex m_;
    std::atomic<std::thread::id> holder_{};
};

// Releases the GIL, then takes the lock; on leaving, lets the lock go, then takes the GIL back. Needs the GIL held.
// take_gil() takes the GIL back early, with the lock still held (lock, then GIL: the allowed order), to make Python
// objects from what the lock guards; drop_gil() lets it go again (a long copy into an object only this thread has).
class Locked {
public:
    explicit Locked(ObjLock& l) : nogil_(std::in_place), lk_(l) {}
    void take_gil() { nogil_.reset(); }
    void drop_gil() {
        if (!nogil_) nogil_.emplace();
    }

private:
    std::optional<py::gil_scoped_release> nogil_;  // first: released before the lock is taken, re-acquired after it is let go
    std::unique_lock<ObjLock> lk_;
};

uint64_t now_ns() {
    return static_cast<uint64_t>(duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count());
}

milliseconds to_ms(double seconds) {
    if (seconds < 0) seconds = 0;
    return milliseconds(static_cast<int64_t>(seconds * 1000.0 + 0.5));
}

// the segment's size if it exists, else -1
long long segment_size(const std::string& name) {
    int fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) return -1;
    struct stat st {};
    long long size = fstat(fd, &st) == 0 ? static_cast<long long>(st.st_size) : -1;
    close(fd);
    return size;
}

// a segment's identity: a publisher that starts over (unlink, create) makes a new file, another inode (tmpfs numbers
// them from a counter that only grows). Not the ctime: writes through the mapping update it, so a segment its publisher
// wrote and left looked like a new one, and the subscriber attached to it again (broadcast mode: read it again).
struct SegInfo {
    long long size = -1;  // -1: no segment
    unsigned long long ino = 0;
    bool denied = false;  // exists, but another user's (shm_open: EACCES)
    bool same(const SegInfo& o) const { return ino == o.ino; }
};

SegInfo segment_info(const std::string& name) {
    SegInfo out;
    int fd = shm_open(name.c_str(), O_RDONLY, 0);
    if (fd < 0) {
        out.denied = errno == EACCES;
        return out;
    }
    struct stat st {};
    if (fstat(fd, &st) == 0) {
        out.size = static_cast<long long>(st.st_size);
        out.ino = static_cast<unsigned long long>(st.st_ino);
    }
    close(fd);
    return out;
}

// A subscriber's link to its publisher's segment, made again whenever needed (auto-reconnect):
//  - no segment yet: not attached; attaches when the publisher creates it (a subscriber can start first)
//  - attached, its publisher gone (closed or crashed) and the topic now another segment (the publisher started
//    over): the old one is let go and the new one attached
//  - attached, publisher gone, same segment: stays (a publisher that takes the segment over makes it alive again)
//  - a segment that exists but is not initialised yet (its publisher still creating it): not attached yet either
// The size check runs at every attach: the wrong sizes raise ValueError rather than map past the segment's end.
// get() runs at every receive, so its syscalls are rate-limited (at most one round per CHECK_EVERY):
//  - publisher alive: kill(pid, 0) again only once CHECK_EVERY has passed, or at once if the segment's writer pid
//    changed (a clean exit sets it to 0: seen at the next call). A crash is seen within CHECK_EVERY.
//  - publisher gone, same segment: the segment is looked up again (shm_open + fstat) only once CHECK_EVERY has passed,
//    or at once if the old ring has something unread (never read from the old segment once it was replaced) or its
//    writer pid changed (a publisher taking the segment over).
// Not thread-safe: its owner calls it under the owner's lock.
template <typename Base>
class Attachment {
public:
    // make(late): late is true when this attach comes after a get() that found no segment (or let one go): the
    // segment's messages were all published since this subscriber was waiting for them (broadcast: read them all)
    using Factory = std::function<std::unique_ptr<Base>(bool late)>;
    static constexpr steady_clock::duration CHECK_EVERY = milliseconds(20);
    Attachment(std::string name, Factory make, bool reconnect)
        : name_(std::move(name)), make_(std::move(make)), reconnect_(reconnect) {}

    Base* get() {
        if (impl_) {
            if (!reconnect_) return impl_.get();
            const pid_t pid = impl_->writer_pid();
            const auto now = steady_clock::now();
            if (pid == checked_pid_ && now < next_check_ && (alive_ || !impl_->has_unread())) return impl_.get();
            next_check_ = now + CHECK_EVERY;
            checked_pid_ = pid;
            alive_ = impl_->publisher_alive();  // kill(pid, 0) and the pid's start time
            if (alive_) return impl_.get();
            SegInfo seg = segment_info(name_);
            if (seg.size > 0 && seg.same(seg_)) return impl_.get();
            retired_dropped_ += impl_->dropped();
            impl_.reset();  // its publisher gone and the segment replaced (or removed)
            late_ = true;
        }
        SegInfo now = segment_info(name_);
        if (now.denied) throw std::runtime_error("fastmq: permission denied on " + name_ + ": another user's segment");
        if (now.size <= 0) {  // none yet (or being created)
            late_ = true;
            return nullptr;
        }
        try {
            impl_ = make_(late_);
        } catch (const fastmq::SegmentNotReady&) {
            late_ = true;
            return nullptr;  // its publisher has not finished creating it: try again at the next call
        }
        seg_ = now;
        ++attaches_;
        next_check_ = {};  // the new one checked at the next call
        return impl_.get();
    }
    Base* current() const { return impl_.get(); }
    std::shared_ptr<Base> shared() const { return impl_; }  // keeps this mapping alive (a buffer handed to Python)
    size_t attaches() const { return attaches_; }
    // broadcast mode: messages missed, over every attachment
    uint64_t dropped() const { return retired_dropped_ + (impl_ ? impl_->dropped() : 0); }

private:
    std::string name_;
    Factory make_;
    bool reconnect_;
    std::shared_ptr<Base> impl_;  // shared: a buffer handed to Python keeps the mapping it points into
    SegInfo seg_;
    size_t attaches_ = 0;
    uint64_t retired_dropped_ = 0;  // what the attachments let go missed
    bool late_ = false;
    steady_clock::time_point next_check_{};  // the next liveness / segment check is due then
    pid_t checked_pid_ = 0;                  // the writer pid that check saw
    bool alive_ = false;                     // and its verdict
};

// waits in slices, re-attaching between them: up to `timeout_s` (0: one try). attempt(base, slice_s) -> got
template <typename Base, typename Attempt>
bool with_reconnect(Attachment<Base>& link, double timeout_s, Attempt&& attempt) {
    const auto deadline = steady_clock::now() + duration_cast<steady_clock::duration>(duration<double>(std::max(timeout_s, 0.0)));
    for (;;) {
        const double left = duration<double>(deadline - steady_clock::now()).count();
        if (Base* b = link.get()) {
            if (attempt(b, std::clamp(left, 0.0, 0.05))) return true;
        } else if (left > 0) {
            std::this_thread::sleep_for(duration<double>(std::min(left, 0.002)));
        }
        if (steady_clock::now() >= deadline) return false;
    }
}

void check_segment(const std::string& name, size_t expected, const char* what) {
    long long size = segment_size(name);
    if (size >= 0 && static_cast<size_t>(size) != expected) {
        throw std::invalid_argument(std::string("fastmq: topic ") + name + " exists with " + std::to_string(size) +
                                    " bytes, a " + what + " of these sizes needs " + std::to_string(expected) +
                                    ": use the publisher's sizes, or remove a stale segment with fastmq.unlink()");
    }
}

fastmq::NodeOptions make_options(fastmq::WaitPolicy policy, double sleep_s, double connect_timeout_s, bool unlink_on_exit,
                                 bool broadcast = false) {
    fastmq::NodeOptions o;
    o.broadcast = broadcast;
    o.policy = policy;
    o.sleep_interval = microseconds(static_cast<int64_t>(sleep_s * 1e6));
    // the C++ subscribers try to attach only while the timeout lasts: 0 would never try. The binding attaches only
    // once the segment is there (Attachment), so this is only the attach itself.
    o.connect_timeout = std::max(to_ms(connect_timeout_s), milliseconds(100));
    o.unlink_on_exit = unlink_on_exit;
    return o;
}

// waits as the subscribers do: spin, then (Hybrid) sleep; NonBlocking: one try
template <typename TryFn>
bool wait_for(TryFn&& attempt, const fastmq::NodeOptions& o, double timeout_s) {
    if (attempt()) return true;
    if (o.policy == fastmq::WaitPolicy::NonBlocking || timeout_s <= 0) return false;
    const auto deadline = steady_clock::now() + duration_cast<steady_clock::duration>(duration<double>(timeout_s));
    for (int spins = 1;; ++spins) {
        if (attempt()) return true;
        const bool sleeping = o.policy == fastmq::WaitPolicy::Hybrid && spins > 200;
        if (sleeping) std::this_thread::sleep_for(o.sleep_interval);
        else FASTMQ_CPU_RELAX();
        // the clock every 16 spins while spinning (a try is a few loads), at every wake-up while sleeping
        if ((sleeping || (spins & 15) == 0) && steady_clock::now() >= deadline) return false;
    }
}

// ---- inline (small messages) --------------------------------------------------------------------------------------

struct Message {
    py::bytes data;
    uint32_t type;
    uint64_t timestamp_ns;
};

struct PubBase {
    virtual ~PubBase() = default;
    virtual bool publish(const uint8_t* p, size_t n, uint32_t type, uint64_t ts, double timeout_s) = 0;
    virtual size_t max_size() const = 0;
    virtual size_t capacity() const = 0;
};

struct SubBase {
    virtual ~SubBase() = default;
    // false: nothing in time; throws CorruptedError on a checksum or sequence failure. The message's bytes are
    // [data, data + n) in this object's buffer: valid until its next receive.
    virtual bool receive(const uint8_t*& data, size_t& n, uint32_t& type, uint64_t& ts, double timeout_s) = 0;
    virtual bool publisher_alive() const = 0;
    virtual pid_t writer_pid() const = 0;  // as the segment records it (no syscall)
    virtual bool has_unread() = 0;
    virtual uint64_t dropped() const = 0;
    virtual bool broadcast() const = 0;
    virtual size_t max_size() const = 0;
    virtual size_t capacity() const = 0;
};

template <size_t N, size_t C>
struct Pub final : PubBase {
    using Msg = fastmq::Blob<N>;
    fastmq::InlinePublisher<Msg, C> pub;
    fastmq::NodeOptions opts;
    std::unique_ptr<Msg> buf{new Msg{}};
    size_t dirty = 0;  // buf->data beyond this is zero

    Pub(const std::string& name, fastmq::NodeOptions o) : pub(name, o), opts(o) {}

    bool publish(const uint8_t* p, size_t n, uint32_t type, uint64_t ts, double timeout_s) override {
        if (n > N) throw std::invalid_argument("fastmq: message of " + std::to_string(n) + " bytes, max_size is " + std::to_string(N));
        buf->size = static_cast<uint32_t>(n);
        buf->type = type;
        buf->timestamp_ns = ts ? ts : now_ns();
        std::memcpy(buf->data, p, n);
        // the unused tail stays zero (a deterministic checksum, which covers the whole Blob): only what the last
        // message wrote past n is cleared, not all N bytes each time
        if (n < dirty) std::memset(buf->data + n, 0, dirty - n);
        dirty = n;
        if (opts.policy == fastmq::WaitPolicy::NonBlocking || opts.broadcast || timeout_s <= 0) return pub.try_publish(*buf);
        return pub.publish(*buf, to_ms(timeout_s));
    }
    size_t max_size() const override { return N; }
    size_t capacity() const override { return C; }
};

template <size_t N, size_t C>
struct Sub final : SubBase {
    using Msg = fastmq::Blob<N>;
    fastmq::InlineSubscriber<Msg, C> sub;
    fastmq::NodeOptions opts;
    std::unique_ptr<Msg> buf{new Msg{}};

    Sub(const std::string& name, fastmq::NodeOptions o) : sub(name, o), opts(o) {}

    bool receive(const uint8_t*& data, size_t& n, uint32_t& type, uint64_t& ts, double timeout_s) override {
        bool corrupted = false;
        bool got = wait_for([&] { return sub.try_receive(*buf, &corrupted) || corrupted; }, opts, timeout_s);
        if (corrupted) throw CorruptedError("fastmq: corrupted message (checksum or sequence) on this topic");
        if (!got) return false;
        data = buf->data;
        n = buf->size <= N ? buf->size : N;
        type = buf->type;
        ts = buf->timestamp_ns;
        return true;
    }
    bool publisher_alive() const override { return sub.is_publisher_alive(); }
    pid_t writer_pid() const override { return sub.publisher_pid(); }
    bool has_unread() override { return sub.has_unread(); }
    uint64_t dropped() const override { return sub.dropped(); }
    bool broadcast() const override { return sub.broadcast(); }
    size_t max_size() const override { return N; }
    size_t capacity() const override { return C; }
};

// the supported sizes: max_size in bytes, capacity in messages
template <size_t... V> struct List {};
using InlineSizes = List<64, 256, 1024, 4096, 16384, 65536>;
using InlineCaps = List<4, 16, 64, 256, 1024>;

template <template <size_t, size_t> class T, size_t N, size_t... Cs>
std::unique_ptr<typename std::conditional<std::is_base_of_v<PubBase, T<N, 4>>, PubBase, SubBase>::type>
pick_cap(size_t cap, List<Cs...>, const std::string& name, const fastmq::NodeOptions& o, const char* what) {
    using Base = typename std::conditional<std::is_base_of_v<PubBase, T<N, 4>>, PubBase, SubBase>::type;
    std::unique_ptr<Base> out;
    ((cap == Cs ? (check_segment(name, sizeof(typename fastmq::InlineRing<fastmq::Blob<N>, Cs>), what),
                   out = std::make_unique<T<N, Cs>>(name, o), true) : false) || ...);
    if (!out) throw std::invalid_argument("fastmq: capacity must be one of 4, 16, 64, 256, 1024");
    return out;
}

template <template <size_t, size_t> class T, size_t... Ns>
auto pick_inline(size_t max_size, size_t cap, List<Ns...>, const std::string& name, const fastmq::NodeOptions& o, const char* what) {
    using Base = typename std::conditional<std::is_base_of_v<PubBase, T<64, 4>>, PubBase, SubBase>::type;
    std::unique_ptr<Base> out;
    ((max_size == Ns ? (out = pick_cap<T, Ns>(cap, InlineCaps{}, name, o, what), true) : false) || ...);
    if (!out) throw std::invalid_argument("fastmq: max_size must be one of 64, 256, 1024, 4096, 16384, 65536");
    return out;
}

class Publisher {
public:
    Publisher(const std::string& topic, size_t max_size, size_t capacity, fastmq::WaitPolicy policy, double sleep_s,
              bool unlink_on_exit, bool broadcast)
        : topic_(shm_name(topic)), broadcast_(broadcast),
          impl_(pick_inline<Pub>(max_size, capacity, InlineSizes{}, topic_,
                                 make_options(policy, sleep_s, 0, unlink_on_exit, broadcast), "Publisher")) {}

    bool publish(py::buffer data, uint32_t type, uint64_t timestamp_ns, double timeout) {
        py::buffer_info info = data.request();  // any C-contiguous buffer is sent as its bytes
        const size_t n = static_cast<size_t>(info.size) * static_cast<size_t>(info.itemsize);
        if (info.ndim > 1 && !contiguous(info)) throw std::invalid_argument("fastmq: the buffer must be C-contiguous");
        const auto* p = static_cast<const uint8_t*>(info.ptr);
        Locked lock(lock_);
        return impl_->publish(p, n, type, timestamp_ns, timeout);
    }

    const std::string& topic() const { return topic_; }
    size_t max_size() const { return impl_->max_size(); }
    size_t capacity() const { return impl_->capacity(); }
    bool broadcast() const { return broadcast_; }

    static bool contiguous(const py::buffer_info& info) {
        py::ssize_t stride = info.itemsize;
        for (py::ssize_t k = info.ndim - 1; k >= 0; --k) {
            if (info.strides[k] != stride) return false;
            stride *= info.shape[k];
        }
        return true;
    }

private:
    std::string topic_;
    bool broadcast_;
    std::unique_ptr<PubBase> impl_;
    ObjLock lock_;  // around impl_->publish (it shares one message buffer, and the ring has one writer)
};

class Subscriber {
public:
    Subscriber(const std::string& topic, size_t max_size, size_t capacity, fastmq::WaitPolicy policy, double sleep_s,
               double connect_timeout, bool unlink_on_exit, bool reconnect)
        : topic_(shm_name(topic)), max_size_(max_size), capacity_(capacity),
          link_(topic_, [this, o = make_options(policy, sleep_s, connect_timeout, unlink_on_exit)](bool late) {
                    fastmq::NodeOptions opts = o;
                    opts.from_oldest = late;
                    return pick_inline<Sub>(max_size_, capacity_, InlineSizes{}, topic_, opts, "Subscriber");
                }, reconnect) {
        check_sizes();
        bool ok;
        {
            py::gil_scoped_release nogil;  // waiting for the publisher
            ok = wait(connect_timeout);
        }
        if (!ok && !reconnect) throw std::runtime_error("fastmq: timed out waiting for a publisher on " + topic_);
    }

    void check_sizes() const {
        bool size_ok = false, cap_ok = false;
        for (size_t v : {64, 256, 1024, 4096, 16384, 65536}) size_ok |= v == max_size_;
        for (size_t v : {4, 16, 64, 256, 1024}) cap_ok |= v == capacity_;
        if (!size_ok) throw std::invalid_argument("fastmq: max_size must be one of 64, 256, 1024, 4096, 16384, 65536");
        if (!cap_ok) throw std::invalid_argument("fastmq: capacity must be one of 4, 16, 64, 256, 1024");
    }

    // attached to a live publisher within `timeout` s
    bool wait(double timeout) {
        const auto deadline = steady_clock::now() + duration_cast<steady_clock::duration>(duration<double>(std::max(timeout, 0.0)));
        for (;;) {
            SubBase* b = link_.get();
            if (b && b->publisher_alive()) return true;
            if (steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(milliseconds(2));
        }
    }

    // the bytes object is made from the subscriber's buffer under the lock, with the GIL taken back (lock, then GIL)
    std::optional<Message> receive(double timeout) {
        const uint8_t* data = nullptr;
        size_t n = 0;
        uint32_t type = 0;
        uint64_t ts = 0;
        Locked lock(lock_);
        if (!with_reconnect(link_, timeout, [&](SubBase* b, double slice) { return b->receive(data, n, type, ts, slice); })) {
            return std::nullopt;
        }
        lock.take_gil();
        return Message{py::bytes(reinterpret_cast<const char*>(data), n), type, ts};
    }

    bool wait_for_publisher(double timeout) {
        Locked lock(lock_);
        return wait(timeout);
    }
    const std::string& topic() const { return topic_; }
    size_t max_size() const { return max_size_; }
    size_t capacity() const { return capacity_; }
    bool publisher_alive() {
        Locked lock(lock_);
        SubBase* b = link_.get();
        return b && b->publisher_alive();
    }
    bool attached() {
        Locked lock(lock_);
        return link_.get() != nullptr;
    }
    size_t attaches() {
        Locked lock(lock_);
        return link_.attaches();
    }
    // messages missed (broadcast mode), over every attachment
    uint64_t dropped() {
        Locked lock(lock_);
        link_.get();
        return link_.dropped();
    }
    bool broadcast() {
        Locked lock(lock_);
        SubBase* b = link_.get();
        return b && b->broadcast();
    }

private:
    std::string topic_;
    size_t max_size_, capacity_;
    Attachment<SubBase> link_;
    ObjLock lock_;  // around everything that uses link_ (get() may replace the attachment)
};

// ---- arena (large frames) -----------------------------------------------------------------------------------------

// A buffer in shared memory handed to Python (a memoryview over it, numpy arrays, slices): it owns a reference to the
// mapping, so the memory stays mapped however long Python keeps any view of it (after the publisher or subscriber is
// deleted, after a reconnect). Memory safety only: what the data holds once the frame is released is up to the
// publisher.
struct SharedBuffer {
    std::shared_ptr<void> keep;
    uint8_t* ptr;
    size_t n;
    bool readonly;
};

py::memoryview shared_view(std::shared_ptr<void> keep, const uint8_t* p, size_t n, bool readonly) {
    return py::memoryview(py::cast(SharedBuffer{std::move(keep), const_cast<uint8_t*>(p), n, readonly}));
}

// a frame's descriptor; in Python receive_into's `info`: attributes and also info["type"] etc. (read-only mapping)
struct FrameInfo {
    uint32_t byte_length, payload_type, width, height;
    uint64_t timestamp_ns;
};
constexpr const char* FRAME_INFO_KEYS[] = {"type", "width", "height", "timestamp_ns", "size"};

py::object frame_info_item(const FrameInfo& f, const std::string& key) {
    if (key == "type") return py::int_(f.payload_type);
    if (key == "width") return py::int_(f.width);
    if (key == "height") return py::int_(f.height);
    if (key == "timestamp_ns") return py::int_(f.timestamp_ns);
    if (key == "size") return py::int_(f.byte_length);
    throw py::key_error(key);
}

// One claim open at a time: the core keeps a single claimed slot. Each claim gets a generation number, and only the
// open claim's generation can publish, so a stale ClaimedFrame cannot publish another claim's descriptor.
struct ArenaPubBase {
    ObjLock lock;  // the publisher's lock, shared with its ClaimedFrames: held around everything below
    virtual ~ArenaPubBase() = default;
    // nullptr: no room (backpressure); throws while another claim is open
    virtual uint8_t* claim(size_t n, uint64_t& gen) = 0;
    virtual void commit(uint64_t gen, uint32_t type, uint32_t w, uint32_t h, uint64_t ts) = 0;  // throws if not open
    virtual void abandon(uint64_t gen) = 0;  // that claim, if open, is dropped unpublished
    virtual size_t capacity() const = 0;
    virtual size_t arena_bytes() const = 0;
};

struct ArenaSubBase {
    virtual ~ArenaSubBase() = default;
    // on_frame(info, data): the data is valid only during the call
    virtual bool receive(const std::function<void(const FrameInfo&, const uint8_t*)>& on_frame, double timeout_s) = 0;
    virtual bool publisher_alive() const = 0;
    virtual pid_t writer_pid() const = 0;  // as the segment records it (no syscall)
    virtual bool has_unread() = 0;
    virtual uint64_t dropped() const { return 0; }  // queue mode only
    virtual size_t capacity() const = 0;
    virtual size_t arena_bytes() const = 0;
};

template <size_t C, size_t B>
struct APub final : ArenaPubBase {
    fastmq::ArenaPublisher<C, B> pub;
    typename fastmq::ArenaPublisher<C, B>::ClaimedFrame frame{};
    bool open = false;
    uint64_t gen_open = 0;  // the open claim's generation (claims count from 1)

    APub(const std::string& name, fastmq::NodeOptions o) : pub(name, o) {}
    uint8_t* claim(size_t n, uint64_t& gen) override {
        if (open) {
            throw std::runtime_error("fastmq: a claimed frame is still open: publish it (or drop it) before claiming "
                                     "or publishing another");
        }
        if (!pub.try_claim(n, frame)) return nullptr;
        open = true;
        gen = ++gen_open;
        return frame.payload_ptr;
    }
    void commit(uint64_t gen, uint32_t type, uint32_t w, uint32_t h, uint64_t ts) override {
        if (!open || gen != gen_open) throw std::runtime_error("fastmq: this frame's claim is no longer open");
        pub.publish(frame, type, w, h, ts ? ts : now_ns());
        open = false;
    }
    // the core's claim only marked the next slot dirty, without advancing write_idx: the next claim reuses it
    void abandon(uint64_t gen) override {
        if (open && gen == gen_open) open = false;
    }
    size_t capacity() const override { return C; }
    size_t arena_bytes() const override { return B; }
};

template <size_t C, size_t B>
struct ASub final : ArenaSubBase {
    fastmq::ArenaSubscriber<C, B> sub;
    fastmq::NodeOptions opts;

    ASub(const std::string& name, fastmq::NodeOptions o) : sub(name, o), opts(o) {}
    bool receive(const std::function<void(const FrameInfo&, const uint8_t*)>& on_frame, double timeout_s) override {
        auto cb = [&](const fastmq::FrameDescriptor& d, const uint8_t* p) {
            on_frame(FrameInfo{d.byte_length, d.payload_type, d.width, d.height, d.timestamp_ns}, p);
        };
        if (opts.policy == fastmq::WaitPolicy::NonBlocking || timeout_s <= 0) {
            return sub.receive_zero_copy(cb, milliseconds(0));
        }
        return sub.receive_zero_copy(cb, to_ms(timeout_s));
    }
    bool publisher_alive() const override { return sub.is_publisher_alive(); }
    pid_t writer_pid() const override { return sub.publisher_pid(); }
    bool has_unread() override { return sub.has_unread(); }
    size_t capacity() const override { return C; }
    size_t arena_bytes() const override { return B; }
};

constexpr size_t MB = 1024 * 1024;
using ArenaCaps = List<4, 8, 16, 32, 64>;
using ArenaMBs = List<1, 4, 16, 64, 256>;

template <template <size_t, size_t> class T, size_t C, size_t... Ms>
auto pick_arena_bytes(size_t mb, List<Ms...>, const std::string& name, const fastmq::NodeOptions& o, const char* what) {
    using Base = typename std::conditional<std::is_base_of_v<ArenaPubBase, T<4, MB>>, ArenaPubBase, ArenaSubBase>::type;
    std::unique_ptr<Base> out;
    ((mb == Ms ? (check_segment(name, sizeof(fastmq::ArenaRing<C, Ms * MB>), what),
                  out = std::make_unique<T<C, Ms * MB>>(name, o), true) : false) || ...);
    if (!out) throw std::invalid_argument("fastmq: arena_mb must be one of 1, 4, 16, 64, 256");
    return out;
}

template <template <size_t, size_t> class T, size_t... Cs>
auto pick_arena(size_t cap, size_t mb, List<Cs...>, const std::string& name, const fastmq::NodeOptions& o, const char* what) {
    using Base = typename std::conditional<std::is_base_of_v<ArenaPubBase, T<4, MB>>, ArenaPubBase, ArenaSubBase>::type;
    std::unique_ptr<Base> out;
    ((cap == Cs ? (out = pick_arena_bytes<T, Cs>(mb, ArenaMBs{}, name, o, what), true) : false) || ...);
    if (!out) throw std::invalid_argument("fastmq: arena capacity must be one of 4, 8, 16, 32, 64");
    return out;
}

// a frame claimed in the arena: fill .buffer, then publish(); writing after publish() is an error the core cannot see.
// Dropped unpublished, its claim is abandoned (the next claim() reuses the space).
class ClaimedFrame {
public:
    ClaimedFrame(std::shared_ptr<ArenaPubBase> owner, uint8_t* ptr, size_t n, uint64_t gen)
        : owner_(std::move(owner)), ptr_(ptr), n_(n), gen_(gen) {}
    ClaimedFrame(ClaimedFrame&& o) noexcept : owner_(std::move(o.owner_)), ptr_(o.ptr_), n_(o.n_), gen_(o.gen_) { o.ptr_ = nullptr; }
    ClaimedFrame(const ClaimedFrame&) = delete;
    ClaimedFrame& operator=(const ClaimedFrame&) = delete;
    ClaimedFrame& operator=(ClaimedFrame&&) = delete;
    ~ClaimedFrame() {
        if (!ptr_ || !owner_) return;
        ObjLock& l = owner_->lock;
        if (l.mine()) {  // (not reached: no Python code runs under a publisher's lock)
            owner_->abandon(gen_);
            return;
        }
        if (!l.try_lock()) {  // GIL first, then the lock
            if (PyGILState_Check()) {
                py::gil_scoped_release nogil;
                l.lock();
            } else {
                l.lock();
            }
        }
        owner_->abandon(gen_);
        l.unlock();
    }

    py::memoryview buffer() {
        uint8_t* p;
        {
            Locked lock(owner_->lock);
            p = ptr_;
        }
        if (!p) throw std::runtime_error("fastmq: this frame was published");
        return shared_view(owner_, p, n_, /*readonly=*/false);
    }
    void publish(uint32_t type, uint32_t width, uint32_t height, uint64_t timestamp_ns) {
        Locked lock(owner_->lock);
        if (!ptr_) throw std::runtime_error("fastmq: this frame was already published");
        owner_->commit(gen_, type, width, height, timestamp_ns);
        ptr_ = nullptr;
    }
    size_t size() const { return n_; }

private:
    std::shared_ptr<ArenaPubBase> owner_;  // the publisher's mapping: alive while this frame or a view of it is
    uint8_t* ptr_;                         // nullptr: published (guarded by owner_->lock)
    size_t n_;
    uint64_t gen_;                         // its claim's generation
};

class ArenaPublisher {
public:
    ArenaPublisher(const std::string& topic, size_t capacity, size_t arena_mb, bool unlink_on_exit)
        : topic_(shm_name(topic)),
          impl_(pick_arena<APub>(capacity, arena_mb, ArenaCaps{}, topic_,
                                 make_options(fastmq::WaitPolicy::NonBlocking, 0, 0, unlink_on_exit), "ArenaPublisher")) {}

    // a copy of `data` in one go; false when the ring or the arena is full
    bool publish(py::buffer data, uint32_t type, uint32_t width, uint32_t height, uint64_t timestamp_ns) {
        py::buffer_info info = data.request();
        if (info.ndim > 1 && !Publisher::contiguous(info)) throw std::invalid_argument("fastmq: the buffer must be C-contiguous");
        const size_t n = static_cast<size_t>(info.size) * static_cast<size_t>(info.itemsize);
        const auto* src = static_cast<const uint8_t*>(info.ptr);
        Locked lock(impl_->lock);
        uint64_t gen = 0;
        uint8_t* dst = impl_->claim(n, gen);
        if (!dst) return false;
        std::memcpy(dst, src, n);
        impl_->commit(gen, type, width, height, timestamp_ns);
        return true;
    }

    // zero-copy: a writable buffer in the shared arena, or None when there is no room; raises while a claim is open
    std::optional<ClaimedFrame> claim(size_t n) {
        uint8_t* p;
        uint64_t gen = 0;
        {
            Locked lock(impl_->lock);
            p = impl_->claim(n, gen);
        }
        if (!p) return std::nullopt;
        return ClaimedFrame(impl_, p, n, gen);
    }

    const std::string& topic() const { return topic_; }
    size_t capacity() const { return impl_->capacity(); }
    size_t arena_bytes() const { return impl_->arena_bytes(); }

private:
    std::string topic_;
    std::shared_ptr<ArenaPubBase> impl_;  // shared with the frames claimed (and their buffers)
};

struct Frame {
    py::bytes data;
    uint32_t type, width, height;
    uint64_t timestamp_ns;
};

class ArenaSubscriber {
public:
    ArenaSubscriber(const std::string& topic, size_t capacity, size_t arena_mb, fastmq::WaitPolicy policy, double sleep_s,
                    double connect_timeout, bool unlink_on_exit, bool reconnect)
        : topic_(shm_name(topic)), capacity_(capacity), arena_mb_(arena_mb),
          link_(topic_, [this, o = make_options(policy, sleep_s, connect_timeout, unlink_on_exit)](bool) {
                    return pick_arena<ASub>(capacity_, arena_mb_, ArenaCaps{}, topic_, o, "ArenaSubscriber");
                }, reconnect) {
        bool cap_ok = false, mb_ok = false;
        for (size_t v : {4, 8, 16, 32, 64}) cap_ok |= v == capacity_;
        for (size_t v : {1, 4, 16, 64, 256}) mb_ok |= v == arena_mb_;
        if (!cap_ok) throw std::invalid_argument("fastmq: arena capacity must be one of 4, 8, 16, 32, 64");
        if (!mb_ok) throw std::invalid_argument("fastmq: arena_mb must be one of 1, 4, 16, 64, 256");
        bool ok;
        {
            py::gil_scoped_release nogil;
            ok = wait(connect_timeout);
        }
        if (!ok && !reconnect) throw std::runtime_error("fastmq: timed out waiting for a publisher on " + topic_);
    }

    bool wait(double timeout) {
        const auto deadline = steady_clock::now() + duration_cast<steady_clock::duration>(duration<double>(std::max(timeout, 0.0)));
        for (;;) {
            ArenaSubBase* b = link_.get();
            if (b && b->publisher_alive()) return true;
            if (steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(milliseconds(2));
        }
    }

    // a copy of the next frame, or None. One copy, arena -> bytes: inside the frame's callback (lock held) the GIL is
    // taken back to allocate the bytes object (lock, then GIL), and let go again for a large memcpy (the object is
    // this thread's alone until returned).
    std::optional<Frame> receive(double timeout) {
        py::object bytes;  // before `lock`: released with the GIL held
        FrameInfo fi{};
        Locked lock(lock_);
        const bool got = with_reconnect(link_, timeout, [&](ArenaSubBase* b, double slice) {
            return b->receive([&](const FrameInfo& f, const uint8_t* p) {
                fi = f;
                lock.take_gil();
                PyObject* raw = PyBytes_FromStringAndSize(nullptr, static_cast<py::ssize_t>(f.byte_length));
                if (!raw) {  // the frame stays unread (not released): the error propagates
                    PyErr_Clear();
                    throw std::bad_alloc();
                }
                bytes = py::reinterpret_steal<py::object>(raw);
                if (f.byte_length >= 64 * 1024) lock.drop_gil();
                std::memcpy(PyBytes_AS_STRING(raw), p, f.byte_length);
            }, slice);
        });
        if (!got) return std::nullopt;
        lock.take_gil();
        return Frame{py::reinterpret_borrow<py::bytes>(bytes), fi.payload_type, fi.width, fi.height, fi.timestamp_ns};
    }

    // zero-copy: callback(frame_info, memoryview) with the frame in the shared arena, valid only during the call.
    // The frame is released when the callback returns, also when it raises (the error is re-raised here): delivering
    // it again would loop forever on a frame the callback cannot handle.
    // Locking: the callback runs under this subscriber's lock with the GIL re-taken (lock, then GIL).
    bool receive_into(const py::function& callback, double timeout) {
        std::exception_ptr err;
        bool got;
        {
            Locked lock(lock_);
            got = with_reconnect(link_, timeout, [&](ArenaSubBase* b, double slice) {
                std::shared_ptr<ArenaSubBase> keep = link_.shared();  // == b: the mapping the view points into
                return b->receive([&](const FrameInfo& f, const uint8_t* p) {
                    py::gil_scoped_acquire gil;
                    try {
                        auto view = shared_view(keep, p, f.byte_length, /*readonly=*/true);
                        callback(py::cast(f), view);
                        view.attr("release")();
                    } catch (...) {
                        err = std::current_exception();
                    }
                }, slice);
            });
        }
        if (err) std::rethrow_exception(err);
        return got;
    }

    bool wait_for_publisher(double timeout) {
        Locked lock(lock_);
        return wait(timeout);
    }
    const std::string& topic() const { return topic_; }
    size_t capacity() const { return capacity_; }
    size_t arena_bytes() const { return arena_mb_ * MB; }
    bool publisher_alive() {
        Locked lock(lock_);
        ArenaSubBase* b = link_.get();
        return b && b->publisher_alive();
    }
    bool attached() {
        Locked lock(lock_);
        return link_.get() != nullptr;
    }
    size_t attaches() {
        Locked lock(lock_);
        return link_.attaches();
    }

private:
    std::string topic_;
    size_t capacity_, arena_mb_;
    Attachment<ArenaSubBase> link_;
    ObjLock lock_;  // around everything that uses link_; held during receive_into's callback
};

}  // namespace

PYBIND11_MODULE(_fastmq, m) {
    m.doc() = "fastmq: lock-free POSIX shared-memory queues (pybind11 binding; see the fastmq package)";
    m.attr("VERSION") = py::make_tuple(fastmq::VERSION_MAJOR, fastmq::VERSION_MINOR, fastmq::VERSION_PATCH);
    m.attr("INLINE_MAX_SIZES") = py::make_tuple(64, 256, 1024, 4096, 16384, 65536);
    m.attr("INLINE_CAPACITIES") = py::make_tuple(4, 16, 64, 256, 1024);
    m.attr("ARENA_CAPACITIES") = py::make_tuple(4, 8, 16, 32, 64);
    m.attr("ARENA_MBS") = py::make_tuple(1, 4, 16, 64, 256);

    static py::exception<CorruptedError> corrupted(m, "CorruptedError", PyExc_RuntimeError);
    py::register_exception_translator([](std::exception_ptr p) {
        try {
            if (p) std::rethrow_exception(p);
        } catch (const CorruptedError& e) {
            py::set_error(corrupted, e.what());
        }
    });

    py::enum_<fastmq::WaitPolicy>(m, "WaitPolicy")
        .value("NonBlocking", fastmq::WaitPolicy::NonBlocking, "one try, return at once")
        .value("BusySpin", fastmq::WaitPolicy::BusySpin, "spin while waiting (lowest latency, a full core)")
        .value("Hybrid", fastmq::WaitPolicy::Hybrid, "spin briefly, then sleep (the default)");

    m.def("unlink", [](const std::string& topic) { return shm_unlink(shm_name(topic).c_str()) == 0; }, py::arg("topic"),
          "Remove a topic's shared-memory segment (a stale one, say); True if it existed.");
    m.def("exists", [](const std::string& topic) { return segment_size(shm_name(topic)) >= 0; }, py::arg("topic"));
    m.def("monotonic_ns", &now_ns, "The timestamps' clock (CLOCK_MONOTONIC, as time.monotonic_ns()).");

    py::class_<Message>(m, "Message")
        .def_readonly("data", &Message::data)
        .def_readonly("type", &Message::type)
        .def_readonly("timestamp_ns", &Message::timestamp_ns)
        .def("__repr__", [](const Message& x) {
            return "<fastmq.Message " + std::to_string(py::len(x.data)) + " bytes, type " + std::to_string(x.type) +
                   ", t " + std::to_string(x.timestamp_ns) + " ns>";
        });

    py::class_<Publisher>(m, "Publisher",
        "Writes a topic (creating it, private to this user). One publisher per topic: another live one, in another "
        "process or in this one, raises RuntimeError.")
        .def(py::init<const std::string&, size_t, size_t, fastmq::WaitPolicy, double, bool, bool>(), py::arg("topic"),
             py::arg("max_size") = 256, py::arg("capacity") = 64, py::arg("policy") = fastmq::WaitPolicy::Hybrid,
             py::arg("sleep") = 100e-6, py::arg("unlink_on_exit") = false, py::arg("broadcast") = false,
             "broadcast: any number of subscribers, each gets every message (the publisher never waits; a subscriber a "
             "whole ring behind skips ahead, Subscriber.dropped). False: one subscriber, publish waits while it is full.")
        .def("publish", &Publisher::publish, py::arg("data"), py::arg("type") = 0, py::arg("timestamp_ns") = 0,
             py::arg("timeout") = 0.05,
             "Send `data` (bytes or any C-contiguous buffer, e.g. a numpy array) of at most max_size bytes. "
             "timestamp_ns 0: now (monotonic). Waits up to `timeout` s while the ring is full (0: no wait); "
             "False if it stayed full.")
        .def_property_readonly("topic", &Publisher::topic)
        .def_property_readonly("max_size", &Publisher::max_size)
        .def_property_readonly("capacity", &Publisher::capacity)
        .def_property_readonly("broadcast", &Publisher::broadcast);

    py::class_<Subscriber>(m, "Subscriber",
        "Reads a topic. It may start before its publisher and re-attaches when the publisher starts over "
        "(reconnect=True): receive() waits for one as for a message. On a broadcast topic any number of subscribers "
        "each get every message.")
        .def(py::init<const std::string&, size_t, size_t, fastmq::WaitPolicy, double, double, bool, bool>(), py::arg("topic"),
             py::arg("max_size") = 256, py::arg("capacity") = 64, py::arg("policy") = fastmq::WaitPolicy::Hybrid,
             py::arg("sleep") = 100e-6, py::arg("connect_timeout") = 0.0, py::arg("unlink_on_exit") = false,
             py::arg("reconnect") = true,
             "connect_timeout: wait this long for a publisher first (reconnect=False: raise if none came).")
        .def("receive", &Subscriber::receive, py::arg("timeout") = 1.0,
             "The next message, or None after `timeout` s (0: no wait), attaching or re-attaching to the publisher "
             "meanwhile. Raises CorruptedError on a bad checksum.")
        .def("wait_for_publisher", &Subscriber::wait_for_publisher, py::arg("timeout") = 1.0,
             "True once attached to a live publisher (within `timeout` s).")
        .def_property_readonly("topic", &Subscriber::topic)
        .def_property_readonly("max_size", &Subscriber::max_size)
        .def_property_readonly("capacity", &Subscriber::capacity)
        .def_property_readonly("publisher_alive", &Subscriber::publisher_alive, "Attached, and its publisher is running.")
        .def_property_readonly("attached", &Subscriber::attached, "Attached to a segment (its publisher may be gone).")
        .def_property_readonly("attaches", &Subscriber::attaches, "How many times it attached (more than 1: reconnected).")
        .def_property_readonly("dropped", &Subscriber::dropped,
                               "Broadcast topics: messages this subscriber missed (it fell a whole ring behind).")
        .def_property_readonly("broadcast", &Subscriber::broadcast, "The topic is in broadcast mode (many subscribers).");

    py::class_<SharedBuffer>(m, "SharedBuffer", py::buffer_protocol(),
                             "Memory in a shared-memory segment; keeps the segment mapped while any view of it lives.")
        .def_buffer([](SharedBuffer& b) {
            return py::buffer_info(b.ptr, 1, py::format_descriptor<uint8_t>::format(), 1,
                                   {static_cast<py::ssize_t>(b.n)}, {static_cast<py::ssize_t>(1)}, b.readonly);
        });

    py::class_<ClaimedFrame>(m, "ClaimedFrame",
        "A frame claimed in the arena: fill .buffer, then .publish() once. Only one claim is open at a time; a frame "
        "dropped unpublished gives its claim up.")
        .def_property_readonly("buffer", &ClaimedFrame::buffer, "A writable memoryview into the shared arena.")
        .def_property_readonly("size", &ClaimedFrame::size)
        .def("publish", &ClaimedFrame::publish, py::arg("type") = 0, py::arg("width") = 0, py::arg("height") = 0,
             py::arg("timestamp_ns") = 0);

    py::class_<ArenaPublisher>(m, "ArenaPublisher", "Writes frames; one publisher per topic, as Publisher.")
        .def(py::init<const std::string&, size_t, size_t, bool>(), py::arg("topic"), py::arg("capacity") = 16,
             py::arg("arena_mb") = 64, py::arg("unlink_on_exit") = false)
        .def("publish", &ArenaPublisher::publish, py::arg("data"), py::arg("type") = 0, py::arg("width") = 0,
             py::arg("height") = 0, py::arg("timestamp_ns") = 0,
             "Copy `data` into the arena and publish it; False when the ring or the arena is full.")
        .def("claim", &ArenaPublisher::claim, py::arg("size"), py::keep_alive<0, 1>(),
             "Zero-copy: a ClaimedFrame of `size` bytes in the arena (fill .buffer, then .publish()), or None when "
             "there is no room. Raises RuntimeError while another claimed frame is open (publish or drop it first); "
             "publish() raises then too.")
        .def_property_readonly("topic", &ArenaPublisher::topic)
        .def_property_readonly("capacity", &ArenaPublisher::capacity)
        .def_property_readonly("arena_bytes", &ArenaPublisher::arena_bytes);

    py::class_<FrameInfo>(m, "FrameInfo",
        "A frame's descriptor, as receive_into's `info`: attributes type, width, height, timestamp_ns, size, and the "
        "same as a read-only mapping (info[\"type\"], keys(), dict(info)).")
        .def_readonly("type", &FrameInfo::payload_type)
        .def_readonly("width", &FrameInfo::width)
        .def_readonly("height", &FrameInfo::height)
        .def_readonly("timestamp_ns", &FrameInfo::timestamp_ns)
        .def_readonly("size", &FrameInfo::byte_length)
        .def("__getitem__", &frame_info_item, py::arg("key"))
        .def("get", [](const FrameInfo& f, const std::string& key, py::object dflt) {
            for (const char* k : FRAME_INFO_KEYS) if (key == k) return frame_info_item(f, key);
            return dflt;
        }, py::arg("key"), py::arg("default") = py::none())
        .def("__contains__", [](const FrameInfo&, const py::object& key) {
            if (!py::isinstance<py::str>(key)) return false;
            const auto k = key.cast<std::string>();
            for (const char* name : FRAME_INFO_KEYS) if (k == name) return true;
            return false;
        })
        .def("__len__", [](const FrameInfo&) { return std::size(FRAME_INFO_KEYS); })
        .def("keys", [](const FrameInfo&) { return py::make_tuple("type", "width", "height", "timestamp_ns", "size"); })
        .def("values", [](const FrameInfo& f) {
            return py::make_tuple(f.payload_type, f.width, f.height, f.timestamp_ns, f.byte_length);
        })
        .def("items", [](const FrameInfo& f) {
            return py::make_tuple(py::make_tuple("type", f.payload_type), py::make_tuple("width", f.width),
                                  py::make_tuple("height", f.height), py::make_tuple("timestamp_ns", f.timestamp_ns),
                                  py::make_tuple("size", f.byte_length));
        })
        .def("__iter__", [](const FrameInfo&) {
            return py::iter(py::make_tuple("type", "width", "height", "timestamp_ns", "size"));
        })
        .def("__eq__", [](const FrameInfo& f, const py::object& other) {
            if (py::isinstance<FrameInfo>(other)) {
                const auto& g = other.cast<const FrameInfo&>();
                return f.payload_type == g.payload_type && f.width == g.width && f.height == g.height &&
                       f.timestamp_ns == g.timestamp_ns && f.byte_length == g.byte_length;
            }
            return py::isinstance<py::dict>(other) && py::dict(py::cast(f)).equal(other);
        })
        .def("__repr__", [](const FrameInfo& f) {
            return "FrameInfo(type=" + std::to_string(f.payload_type) + ", width=" + std::to_string(f.width) +
                   ", height=" + std::to_string(f.height) + ", timestamp_ns=" + std::to_string(f.timestamp_ns) +
                   ", size=" + std::to_string(f.byte_length) + ")";
        });

    py::class_<Frame>(m, "Frame")
        .def_readonly("data", &Frame::data)
        .def_readonly("type", &Frame::type)
        .def_readonly("width", &Frame::width)
        .def_readonly("height", &Frame::height)
        .def_readonly("timestamp_ns", &Frame::timestamp_ns)
        .def("__repr__", [](const Frame& x) {
            return "<fastmq.Frame " + std::to_string(py::len(x.data)) + " bytes, type " + std::to_string(x.type) + ", " +
                   std::to_string(x.width) + "x" + std::to_string(x.height) + ">";
        });

    py::class_<ArenaSubscriber>(m, "ArenaSubscriber", "Reads frames; reconnects as Subscriber does.")
        .def(py::init<const std::string&, size_t, size_t, fastmq::WaitPolicy, double, double, bool, bool>(), py::arg("topic"),
             py::arg("capacity") = 16, py::arg("arena_mb") = 64, py::arg("policy") = fastmq::WaitPolicy::Hybrid,
             py::arg("sleep") = 100e-6, py::arg("connect_timeout") = 0.0, py::arg("unlink_on_exit") = false,
             py::arg("reconnect") = true)
        .def("wait_for_publisher", &ArenaSubscriber::wait_for_publisher, py::arg("timeout") = 1.0)
        .def_property_readonly("attached", &ArenaSubscriber::attached)
        .def_property_readonly("attaches", &ArenaSubscriber::attaches)
        .def("receive", &ArenaSubscriber::receive, py::arg("timeout") = 1.0, "A copy of the next frame, or None.")
        .def("receive_into", &ArenaSubscriber::receive_into, py::arg("callback"), py::arg("timeout") = 1.0,
             "Zero-copy: callback(info: FrameInfo, data: memoryview) with the next frame in the arena (info: attributes "
             "or info[\"type\"] as before); the view is "
             "released when the callback returns. False if nothing came in time. The frame is consumed even if the "
             "callback raises (the exception propagates; the frame is not delivered again). The callback must not "
             "call this subscriber (RuntimeError).")
        .def_property_readonly("topic", &ArenaSubscriber::topic)
        .def_property_readonly("capacity", &ArenaSubscriber::capacity)
        .def_property_readonly("arena_bytes", &ArenaSubscriber::arena_bytes)
        .def_property_readonly("publisher_alive", &ArenaSubscriber::publisher_alive);
}
