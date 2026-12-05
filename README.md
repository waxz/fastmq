# fastmq

A zero-dependency, header-only C++17 lock-free POSIX shared memory (`shm_open` / `mmap`) message queue designed for ultra-low-latency robotics IPC.

`fastmq` provides two specialized transport modes:
* **`InlineRing` (`InlinePublisher` / `InlineSubscriber`)**: Cache-line-aligned (`alignas(64)`) ring buffer for high-frequency control and sensor state messages (e.g., 1000+ Hz IMU, odometry, joint states).
* **`ArenaRing` (`ArenaPublisher` / `ArenaSubscriber`)**: Zero-copy descriptor ring backed by a 64-byte SIMD-aligned contiguous memory pool for multi-megabyte frames (e.g., 30+ Hz LiDAR point clouds, RGB/depth images).

---

## Key Features

* **Lock-Free & Deadlock-Immune**: Uses `std::atomic` (`acquire`/`release`) and atomic sequence state machines (`seq` odd/even commit stamps) instead of OS mutexes—a producer crashing mid-write via `SIGKILL` can never deadlock a subscriber.
* **Automatic Crash Detection & Recovery**: Verifies producer liveness (`kill(pid, 0)`), detects uncommitted/torn writes left by crashed processes, repairs dirty slots automatically, and supports seamless producer takeover.
* **Hardware-Accelerated CRC32C**: Uses native CPU intrinsics (`_mm_crc32_u64` via `-msse4.2` on x86_64 and `__crc32cd` on ARM64) for sub-microsecond payload and descriptor integrity verification.
* **Adaptive Polling & Backpressure**: Configurable `BusySpin`, `Hybrid` (spin-then-sleep), and `NonBlocking` wait policies, plus producer-side ring/arena backpressure protection.
* **RAII Resource Management**: Automatic `munmap()` cleanup via `std::unique_ptr` custom deleters and optional `shm_unlink()` on clean exit.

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

## 5. Project Structure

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
│   └── fastmq_node_subscriber.hpp   # InlineSubscriber and ArenaSubscriber
└── tests/
    ├── cross_proc_imu.cpp           # Cross-process 1000 Hz IMU latency & CPU benchmark
    ├── cross_proc_lidar.cpp         # Cross-process 30 Hz 1.2 MB zero-copy benchmark
    └── run_xproc_test.cmake         # Multi-process CTest runner
```
