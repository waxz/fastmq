#include "fastmq_shm.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

// 1. Small control messages (e.g., IMU / Odometry / Commands)
struct ControlMsg {
    double vx, vy, wz;
    uint64_t seq;
    uint64_t send_ts_ns; // Timestamp for one-way latency measurement
};
using ControlRing = fastmq::InlineRing<ControlMsg, 1024>; // Larger ring for high-freq burst testing

// 2. Large zero-copy frames (e.g., 64 MB Arena for Camera Images & PointClouds)
using SensorArenaRing = fastmq::ArenaRing<16, 64 * 1024 * 1024>;

constexpr const char* CTRL_SHM_NAME   = "/fastmq_ctrl_bench";
constexpr const char* SENSOR_SHM_NAME = "/fastmq_lidar_bench";

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

struct PerfStats {
    std::string name;
    size_t count;
    size_t payload_bytes;
    double elapsed_sec;
    std::vector<uint64_t> latencies_ns;

    void print() {
        std::sort(latencies_ns.begin(), latencies_ns.end());
        uint64_t sum = std::accumulate(latencies_ns.begin(), latencies_ns.end(), 0ULL);
        double avg_ns = latencies_ns.empty() ? 0.0 : static_cast<double>(sum) / latencies_ns.size();
        uint64_t p50 = latencies_ns[latencies_ns.size() * 50 / 100];
        uint64_t p95 = latencies_ns[latencies_ns.size() * 95 / 100];
        uint64_t p99 = latencies_ns[latencies_ns.size() * 99 / 100];
        uint64_t max_ns = latencies_ns.back();

        double msgs_per_sec = count / elapsed_sec;
        double gb_per_sec = (static_cast<double>(count) * payload_bytes) / (elapsed_sec * 1e9);

        std::cout << "====================================================================\n"
                  << " PERFORMANCE REPORT: " << name << "\n"
                  << "====================================================================\n"
                  << std::fixed << std::setprecision(2)
                  << "  Messages Transferred : " << count << " (" << payload_bytes << " bytes/msg)\n"
                  << "  Total Elapsed Time   : " << (elapsed_sec * 1000.0) << " ms\n"
                  << "  Throughput (Msgs)    : " << (msgs_per_sec / 1e6) << " M msg/s ("
                                                   << static_cast<uint64_t>(msgs_per_sec) << " msg/s)\n"
                  << "  Bandwidth            : " << gb_per_sec << " GB/s\n"
                  << "  One-Way Latency (Avg): " << avg_ns << " ns\n"
                  << "  One-Way Latency (p50): " << p50 << " ns\n"
                  << "  One-Way Latency (p95): " << p95 << " ns\n"
                  << "  One-Way Latency (p99): " << p99 << " ns\n"
                  << "  One-Way Latency (Max): " << max_ns << " ns\n"
                  << "====================================================================\n\n";
    }
};

// Benchmark 1: High-Frequency Small Control Messages (InlineRing)
PerfStats benchmark_control_ring(ControlRing* ring, size_t num_messages) {
    PerfStats stats{"ControlRing (InlineRing + Hardware CRC32C)", num_messages, sizeof(ControlMsg), 0.0, {}};
    stats.latencies_ns.reserve(num_messages);

    std::atomic<bool> start_flag{false};

    // Consumer thread
    std::thread consumer([&]() {
        while (!start_flag.load(std::memory_order_acquire)) {
            FASTMQ_CPU_RELAX();
        }
        ControlMsg msg{};
        size_t received = 0;
        while (received < num_messages) {
            bool corrupted = false;
            if (ring->try_pop(msg, &corrupted)) {
                uint64_t recv_ts = now_ns();
                stats.latencies_ns.push_back(recv_ts >= msg.send_ts_ns ? (recv_ts - msg.send_ts_ns) : 0);
                ++received;
            } else if (corrupted) {
                std::cerr << "[Error] Corruption detected at message " << received << "!\n";
                break;
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
    });

    // Producer
    auto t0 = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (size_t i = 0; i < num_messages; ++i) {
        ControlMsg msg{1.5, 0.0, 0.2, i, now_ns()};
        while (!ring->try_push(msg)) {
            FASTMQ_CPU_RELAX();
        }
    }

    consumer.join();
    auto t1 = std::chrono::steady_clock::now();
    stats.elapsed_sec = std::chrono::duration<double>(t1 - t0).count();
    return stats;
}

// Benchmark 2: Large Zero-Copy PointCloud Frames (ArenaRing)
PerfStats benchmark_arena_ring(SensorArenaRing* ring, size_t num_frames, size_t num_points) {
    const size_t frame_bytes = num_points * sizeof(float) * 3; // XYZ float32
    PerfStats stats{"SensorArenaRing (1.2 MB Zero-Copy PointCloud)", num_frames, frame_bytes, 0.0, {}};
    stats.latencies_ns.reserve(num_frames);

    std::atomic<bool> start_flag{false};

    // Consumer thread
    std::thread consumer([&]() {
        while (!start_flag.load(std::memory_order_acquire)) {
            FASTMQ_CPU_RELAX();
        }
        fastmq::FrameDescriptor desc{};
        const uint8_t* raw_ptr = nullptr;
        size_t received = 0;

        while (received < num_frames) {
            bool corrupted = false;
            if (ring->try_read(desc, raw_ptr, &corrupted)) {
                uint64_t recv_ts = now_ns();
                // Touch first float to verify zero-copy read access
                volatile float first_x = *reinterpret_cast<const float*>(raw_ptr);
                (void)first_x;

                stats.latencies_ns.push_back(recv_ts >= desc.timestamp_ns ? (recv_ts - desc.timestamp_ns) : 0);
                ring->release_read(desc);
                ++received;
            } else if (corrupted) {
                std::cerr << "[Error] Arena descriptor corruption detected at frame " << received << "!\n";
                break;
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
    });

    // Producer
    auto t0 = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (size_t i = 0; i < num_frames; ++i) {
        SensorArenaRing::ClaimedFrame frame{};
        while (!ring->try_claim(frame_bytes, frame)) {
            FASTMQ_CPU_RELAX();
        }
        auto* pts = reinterpret_cast<float*>(frame.payload_ptr);
        pts[0] = 4.2f; // Write directly into shared memory arena (zero memcpy)
        ring->publish(frame, /*type=*/2, static_cast<uint32_t>(num_points), /*height=*/1, now_ns());
    }

    consumer.join();
    auto t1 = std::chrono::steady_clock::now();
    stats.elapsed_sec = std::chrono::duration<double>(t1 - t0).count();
    return stats;
}

int main() {
    // Clean up any leftover benchmark segments from previous runs
    shm_unlink(CTRL_SHM_NAME);
    shm_unlink(SENSOR_SHM_NAME);

    bool created_ctrl = false, created_sensor = false;
    auto ctrl_shm   = fastmq::open_or_create_shm<ControlRing>(CTRL_SHM_NAME, true, created_ctrl);
    auto sensor_shm = fastmq::open_or_create_shm<SensorArenaRing>(SENSOR_SHM_NAME, true, created_sensor);

    if (!ctrl_shm || !sensor_shm) {
        std::cerr << "Failed to allocate shared memory rings.\n";
        return 1;
    }

    std::cout << "[fastmq] Running benchmarks (Release + Hardware CRC32C)...\n\n";

    // Run 1,000,000 control messages (40 bytes each)
    auto ctrl_stats = benchmark_control_ring(ctrl_shm.get(), 1'000'000);
    ctrl_stats.print();

    // Run 10,000 point cloud frames (100,000 XYZ points = 1.2 MB each -> 12 GB total)
    auto arena_stats = benchmark_arena_ring(sensor_shm.get(), 10'000, 100'000);
    arena_stats.print();

    // Clean up kernel shared memory segments
    shm_unlink(CTRL_SHM_NAME);
    shm_unlink(SENSOR_SHM_NAME);

    return 0; // Both segments automatically unmapped via RAII ShmPtr
}
