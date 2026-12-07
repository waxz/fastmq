# fastmq

[![CI](https://github.com/waxz/fastmq/actions/workflows/ci.yml/badge.svg)](https://github.com/waxz/fastmq/actions/workflows/ci.yml)

A zero-dependency, header-only C++17 lock-free POSIX shared memory (`shm_open` / `mmap`) message queue designed for ultra-low-latency robotics IPC.

`fastmq` provides two specialized transport modes:
* **`InlineRing` (`InlinePublisher` / `InlineSubscriber`)**: Cache-line-aligned (`alignas(64)`) ring buffer for high-frequency control and sensor state messages (e.g., 1000+ Hz IMU, odometry, joint states).
* **`ArenaRing` (`ArenaPublisher` / `ArenaSubscriber`)**: Zero-copy descriptor ring backed by a 64-byte SIMD-aligned contiguous memory pool for multi-megabyte frames (e.g., 30+ Hz LiDAR point clouds, RGB/depth images).

---

## Key Features

* **Lock-Free & Deadlock-Immune**: Uses `std::atomic` (`acquire`/`release`) and atomic sequence state machines (`seq` odd/even commit stamps) instead of OS mutexes—a producer crashing mid-write via `SIGKILL` can never deadlock a subscriber.
* **Automatic Crash Detection & Recovery**: Verifies producer liveness by pid plus process start time (`/proc/<pid>/stat`, so a recycled pid is not taken for the old publisher); a subscriber then holds the verified publisher by a pidfd, so asking every loop costs well under a microsecond, detects uncommitted/torn writes left by crashed processes, repairs dirty slots automatically, and supports seamless producer takeover.
* **Hardware-Accelerated CRC32C**: Uses native CPU intrinsics (`_mm_crc32_u64` via `-msse4.2` on x86_64 and `__crc32cd` on ARM64) for sub-microsecond payload and descriptor integrity verification; from 768 bytes on x86_64 three interleaved CRC streams joined by precomputed shift tables give about 2.8x the single-stream throughput (64 KB in about 2 µs). Without them a bitwise CRC32C (Castagnoli, `0x82F63B78`) computes the same values, so builds with and without hardware CRC interoperate (CTest `Checksum.CRC32C`).
* **Adaptive Polling & Backpressure**: Configurable `BusySpin`, `Hybrid` (spin-then-sleep), and `NonBlocking` wait policies, plus producer-side ring/arena backpressure protection.
* **RAII Resource Management**: Automatic `munmap()` cleanup via `std::unique_ptr` custom deleters and optional `shm_unlink()` on clean exit.
* **Private Segments**: Segments are created with mode `0600`, and an existing segment is used only if it belongs to the process's effective user (another user's segment, or a `0666` one left by another user, throws `std::runtime_error`). Processes sharing a topic must run as the same user.
* **One or Many Subscribers (inline topics)**: queue mode (the default) has one subscriber and backpressure: the
  publisher waits while the ring is full, nothing is lost. Broadcast mode (`NodeOptions::broadcast` on the publisher,
  `broadcast=True` in Python) has any number of subscribers, in any processes: each reads every message with its own
  cursor (a seqlock read: nothing is written to the segment), the publisher never waits, and a subscriber that falls a
  whole ring behind skips to the oldest message still there and counts what it missed (`dropped()`). See
  [Broadcast mode](#broadcast-mode-many-subscribers).
* **One Publisher per Topic**: Ownership is taken with an atomic compare-and-swap on the segment's `writer_pid`, so of two publishers starting together exactly one wins. A second publisher is refused (`std::runtime_error`) while another live process owns the topic, and also when the same process already has one.

---

## Verified Cross-Process Benchmarks

Measured across independent OS processes (`taskset` core-pinned, Release build with hardware CRC32C):

| Stream & Wait Policy | Rate | Cross-Process p50 Latency | Cross-Process p99 Latency | Subscriber CPU Load |
| :--- | :--- | :--- | :--- | :--- |
| **IMU (`64 B`, Busy-Spin)** | 1,000 Hz | **0.33 µs** | **0.89 µs** | 100.00% (1 core) |
| **IMU (`64 B`, Hybrid Sleep)** | 1,000 Hz | **93.14 µs** | **155.17 µs** | **3.57%** |
| **LiDAR PointCloud (`1.2 MB`, Hybrid)** | 30 Hz | **574.84 µs** (`0.57 ms`) | **1,051.44 µs** (`1.05 ms`) | **1.30%** |

---

## 1. Configure and Build

### Using CMake Presets (Recommended)
```bash
# Release build (enables -O3 and -march=native hardware CRC32C)
cmake --preset release
cmake --build --preset release

# Run CTest verification suite (crash recovery + cross-process benchmarks)
ctest --preset release -V
```

### Standard CMake Build
```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

### Running Sanitizer Verification (ASan/UBSan & TSan)
```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake --preset asan && cmake --build --preset asan && ctest --preset asan -V

# ThreadSanitizer
cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan -R CrossProcess -V
```

CI (`.github/workflows/ci.yml`) runs these on every push and pull request: gcc and clang on x86_64, gcc on arm64, a software-CRC32C build (`-DFASTMQ_ENABLE_HW_CRC=OFF`), ASan/UBSan, TSan, and the Python tests on 3.10 to 3.13.

---

## 2. Install

```bash
# Option A: Install to a local user prefix (no sudo required)
cmake --install build/release --prefix "$HOME/.local"

# Option B: Install system-wide to /usr/local
sudo cmake --install build/release
```
*(Note: If you built using `cmake -B build`, replace `build/release` with `build`.)*

---

## 3. Use in Your CMake Project

Link against **`fastmq::fastmq`**. CMake automatically propagates include paths, C++17 requirements, `Threads::Threads`, `librt`, and hardware CRC32C flags.

```cmake
cmake_minimum_required(VERSION 3.16)
project(robot_perception LANGUAGES CXX)

find_package(fastmq 1.0 REQUIRED)

add_executable(lidar_node src/lidar_node.cpp)
target_link_libraries(lidar_node PRIVATE fastmq::fastmq)
```
*(If installed to `$HOME/.local`, pass `-DCMAKE_PREFIX_PATH="$HOME/.local"` when configuring your downstream project.)*

---

## 4. Quick Start Examples

### High-Frequency Control / IMU (`InlinePublisher` & `InlineSubscriber`)
```cpp
#include <fastmq/fastmq.hpp>
#include <iostream>

struct ImuMsg {
    double ax, ay, az;
    double gx, gy, gz;
    uint64_t seq;
};

// Producer process
void run_imu_driver() {
    fastmq::InlinePublisher<ImuMsg, 64> pub("/imu/data");
    pub.publish(ImuMsg{0.01, -0.02, 9.81, 0.0, 0.0, 0.0, 1});
}

// Consumer process
void run_state_estimator() {
    fastmq::NodeOptions opts;
    opts.policy = fastmq::WaitPolicy::Hybrid;
    opts.sleep_interval = std::chrono::microseconds(100);

    fastmq::InlineSubscriber<ImuMsg, 64> sub("/imu/data", opts);

    ImuMsg msg{};
    if (sub.receive(msg)) {
        std::cout << "IMU seq=" << msg.seq << " az=" << msg.az << "\n";
    }
}
```

### Zero-Copy Large Payloads (`ArenaPublisher` & `ArenaSubscriber`)
```cpp
#include <fastmq/fastmq.hpp>
#include <iostream>

// Producer process (writes directly into 64-byte SIMD-aligned shared arena)
void run_lidar_driver() {
    fastmq::DefaultArenaPublisher pub("/lidar/points");

    constexpr size_t num_points = 100'000;
    constexpr size_t byte_len = num_points * sizeof(float) * 3;

    fastmq::DefaultArenaPublisher::ClaimedFrame frame{};
    if (pub.try_claim(byte_len, frame)) {
        auto* xyz = reinterpret_cast<float*>(frame.payload_ptr);
        xyz[0] = 1.25f;
        xyz[1] = -0.40f;
        xyz[2] = 3.10f;

        pub.publish(frame, /*payload_type=*/2, num_points, /*height=*/1, /*timestamp_ns=*/1733450000ULL);
    }
}

// Consumer process (reads directly from shared memory with zero memcpy)
void run_perception() {
    fastmq::DefaultArenaSubscriber sub("/lidar/points");

    sub.receive_zero_copy([](const fastmq::FrameDescriptor& desc, const uint8_t* raw_data) {
        const auto* xyz = reinterpret_cast<const float*>(raw_data);
        std::cout << "Received " << desc.width << " points, first X=" << xyz[0] << "\n";
    }); // Arena slot is automatically released when the callback returns
}
```

---

### Broadcast mode: many subscribers

A queue-mode topic has one reader: the read index lives in the segment, so a second subscriber takes messages from
the first (each gets some). For a topic several processes read (robot state for a controller, a viewer and a logger),
the publisher sets broadcast mode:

```cpp
fastmq::NodeOptions po;
po.broadcast = true;                                   // set by the publisher; subscribers follow the topic's mode
fastmq::InlinePublisher<JointState, 64> pub("/robot/state", po);
pub.publish(state);                                    // never waits: the oldest slot is overwritten

fastmq::InlineSubscriber<JointState, 64> viewer("/robot/state");   // as many as needed, in any processes
fastmq::InlineSubscriber<JointState, 64> logger("/robot/state");
JointState s{};
while (viewer.receive(s)) { /* every message, in order, unless it falls a ring behind */ }
viewer.dropped();                                      // messages it missed (it was a whole ring behind)
```

- **Where a subscriber starts:** one that attaches to a running topic starts at the next message (it gets nothing old).
  In Python, one that was waiting for its publisher (it started first, or the publisher started over on a fresh
  segment) starts at the oldest message in the ring, so it gets the publisher's first messages too
  (`NodeOptions::from_oldest` in C++).
- **Slow subscribers:** the publisher does not wait for anyone. A subscriber more than `capacity` messages behind
  skips to the oldest message still in the ring; a slot overwritten while it was being copied is detected (its
  sequence changed) and skipped. Both count in `dropped()`. Choose `capacity` larger than the longest burst a
  subscriber can fall behind by, to lose nothing.
- **Integrity:** each read is a seqlock read: the slot's sequence before and after the copy, then the CRC32C. Under a
  publisher lapping a 4-slot ring 13 M times a second with four readers, no torn or corrupted message got through
  (CTest `Broadcast.ManySubscribers`). ThreadSanitizer reports the seqlock copy itself as a race (it is one, by
  design: the sequence re-check discards it).
- **The mode is the publisher's:** it is kept in the segment's magic (`FMQ3` broadcast, `FMQ1` queue), and a
  publisher taking over a segment sets its own mode. A subscriber that was reading a queue topic that becomes
  broadcast goes on from what it had not read yet; a topic that goes back to queue mode starts its queue at the
  newest message.
- Arena topics (large frames) stay single-subscriber: their frames' space is reused only after the reader has
  released them, so a second reader would need its own release.
- Queue-mode latency is unchanged (busy-spin p50 0.17–0.21 µs before and after on this machine).

## 5. Python Binding

A pybind11 module with the same queues: `Publisher` / `Subscriber` (InlineRing, small messages) and
`ArenaPublisher` / `ArenaSubscriber` (ArenaRing, large frames, copied or zero-copy).

```bash
uv pip install --python ~/.venv-robot/bin/python .     # or: pip install .   (scikit-build-core + pybind11, fetched)
pip install git+https://github.com/waxz/fastmq         # without a clone
python -m pytest python/tests                          # needs pytest and numpy; run it from outside a folder that
                                                       # contains this checkout as fastmq/ (it would shadow the package)
python python/examples/round_trip.py --policy Hybrid   # round trip between two Python processes
```

```python
import fastmq, numpy as np

# small messages: bytes or any C-contiguous buffer, up to max_size bytes
pub = fastmq.Publisher("joint_cmd", max_size=256, capacity=64)
pub.publish(np.array([0.1, 0.2, 0.3]), type=1)            # timestamp: now (time.monotonic_ns's clock)

sub = fastmq.Subscriber("joint_cmd", max_size=256, capacity=64)   # another process, the same sizes; may start first
msg = sub.receive(timeout=0.01)                           # a Message (data, type, timestamp_ns), or None
q = np.frombuffer(msg.data, np.float64)

# large frames
cam = fastmq.ArenaPublisher("camera", capacity=16, arena_mb=64)
frame = cam.claim(img.nbytes)                             # zero-copy: a writable view into shared memory
np.frombuffer(frame.buffer, np.uint8)[:] = img.ravel()
frame.publish(type=1, width=640, height=480)

view = fastmq.ArenaSubscriber("camera", capacity=16, arena_mb=64)
view.receive_into(lambda info, data: show(np.frombuffer(data, np.uint8)))   # zero-copy; `data` valid in the call
                                                          # info: a FrameInfo, info.type or info["type"]
f = view.receive(timeout=0.1)                             # or a copy: a Frame (data, type, width, height, timestamp_ns)
```

- The sizes are template parameters in C++, chosen at run time in Python from: `max_size` 64, 256, 1024, 4096,
  16384, 65536 bytes; `capacity` 4, 16, 64, 256, 1024 messages; arena `capacity` 4, 8, 16, 32, 64 frames and
  `arena_mb` 1, 4, 16, 64, 256.
- **Reconnecting:** a subscriber can start before its publisher. `receive()` waits for the publisher as it waits for a
  message, and `wait_for_publisher(timeout)` waits for it explicitly. When the publisher has gone (closed or crashed)
  and the topic is a new segment (a publisher that started over: `unlink`, then create), the subscriber re-attaches
  to it; `attaches` counts how often it attached. The checks are rate-limited (no syscall per `receive()`): a clean
  exit of the publisher is seen at once, a crash and a new segment within 20 ms. `reconnect=False` keeps the strict behaviour: the constructor
  raises if no publisher came within `connect_timeout`. Processes can therefore start in any order and restart freely.
  The connect timeout given to the C++ subscriber is at least 100 ms (with 0 it would never attach).
- Both ends of a topic must use the same sizes. The binding checks the segment's size before mapping it and raises
  `ValueError` on a mismatch (the C++ core would map past the end of the file). `fastmq.unlink(topic)` removes a
  stale segment.
- **Many subscribers:** `fastmq.Publisher(topic, ..., broadcast=True)` makes a broadcast topic: any number of
  `Subscriber`s each get every message (see [Broadcast mode](#broadcast-mode-many-subscribers)); `publish()` never
  waits there. `Subscriber.dropped` counts the messages a subscriber missed by falling a whole ring behind (over every
  re-attach); `Publisher.broadcast` and `Subscriber.broadcast` give the topic's mode. Without `broadcast` a topic is a
  queue with one subscriber: a second one would take messages from the first.
- One publisher per topic. A second publisher is refused
  (`RuntimeError`) while another live process owns the topic, and also in the same process (two
  `fastmq.Publisher(topic)` objects): delete the first one before making another. A publisher stays alive while a
  `ClaimedFrame` or a buffer of it does.
- Segments are private to their user (mode `0600`); a segment owned by another user is refused (`RuntimeError`).
- `policy`: `WaitPolicy.Hybrid` (default), `BusySpin` or `NonBlocking`. Blocking calls release the GIL.
- **Threads:** each object has a lock around its native calls, so one object can be used from several threads (its
  calls run one at a time). The GIL is released before the lock is taken.
- **Claims:** `ArenaPublisher.claim()` returns a `ClaimedFrame`; only one claim is open at a time. Another `claim()`
  or `publish()` while one is open raises `RuntimeError` (it used to overwrite the open claim's descriptor). Publish a
  frame once; a frame dropped without `publish()` gives its claim up.
- **`receive_into` callbacks:** the frame is consumed when the callback returns, also when it raises: the exception
  propagates to the caller and the frame is not delivered again (re-delivering would loop forever on a frame the
  callback cannot handle). Use `receive()` (a copy) if a frame must survive a failed handler. The callback must not
  call its own subscriber (that raises `RuntimeError`). `info` is a `fastmq.FrameInfo` (type, width, height,
  timestamp_ns, size) read as attributes (`info.type`) or as a read-only mapping (`info["type"]`, `dict(info)`); it
  used to be a dict, so code that indexes it keeps working, but it can no longer be modified in place.
- A checksum or sequence failure raises `fastmq.CorruptedError`.
- **Talking to C++:** a Python message is a `fastmq::Blob<max_size>` (`include/fastmq/fastmq_blob.hpp`: a 16-byte
  header of size, type and timestamp, then the data). `fastmq::InlinePublisher<fastmq::Blob<256>, 64>` in C++ is
  `fastmq.Publisher(topic, max_size=256, capacity=64)` in Python. Arena frames are the same on both sides.
- **Round trip measured:** between two Python processes on this machine, 7 float64 values sent and echoed back
  (`python/examples/round_trip.py`) took a median of 2.0 µs. The 99th percentile was 5.5 µs with Hybrid and
  3.1 µs with BusySpin. This was back-to-back traffic: with Hybrid, a subscriber that has gone to sleep wakes after
  its `sleep` interval (100 µs).
- `-march=native` is on by default, so a wheel built here is for this CPU. For a portable wheel, build with
  `-C cmake.define.FASTMQ_ENABLE_NATIVE_ARCH=OFF`.

---

## 6. Project Structure

```text
fastmq/
├── CMakeLists.txt                   # Library target (fastmq::fastmq), install & CTest rules
├── CMakePresets.json                # Release, ASan+UBSan, and TSan build/test presets
├── cmake/
│   └── fastmqConfig.cmake.in        # Package config template for find_package(fastmq)
├── include/fastmq/
│   ├── fastmq.hpp                   # Umbrella header
│   ├── fastmq_shm.hpp               # Lock-free InlineRing, ArenaRing, RingSlot<T>, CRC32C
│   ├── fastmq_node_common.hpp       # WaitPolicy and NodeOptions
│   ├── fastmq_node_publisher.hpp    # InlinePublisher and ArenaPublisher
│   ├── fastmq_node_subscriber.hpp   # InlineSubscriber and ArenaSubscriber
│   └── fastmq_blob.hpp              # Blob<N>: the Python binding's message type
├── pyproject.toml                   # Python package build (scikit-build-core + pybind11)
├── python/
│   ├── src/fastmq_py.cpp            # pybind11 module fastmq._fastmq
│   ├── fastmq/__init__.py           # the Python package
│   ├── tests/test_fastmq.py         # pytest: round trips, arena zero-copy, size checks, cross-process, broadcast
│   └── examples/round_trip.py       # cross-process round-trip latency
└── tests/
    ├── cross_proc_imu.cpp           # Cross-process 1000 Hz IMU latency & CPU benchmark
    ├── cross_proc_lidar.cpp         # Cross-process 30 Hz 1.2 MB zero-copy benchmark
    ├── crc32c_check.cpp             # CRC32C: hardware path == software reference
    ├── broadcast_check.cpp          # Broadcast mode: forked subscribers under a lapping publisher, then lossless
    └── run_xproc_test.cmake         # Multi-process CTest runner
```
