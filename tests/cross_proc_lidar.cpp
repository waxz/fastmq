#include "fastmq_shm.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

using LidarRing = fastmq::ArenaRing<16, 64 * 1024 * 1024>; // 64 MB Shared Arena
constexpr const char* LIDAR_SHM_NAME = "/fastmq_xproc_lidar";
constexpr size_t NUM_POINTS  = 100'000; // 1.2 MB XYZ float32 cloud
constexpr size_t CLOUD_BYTES = NUM_POINTS * sizeof(float) * 3;

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

inline uint64_t process_cpu_time_ns() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

int run_publisher(size_t total_frames) {
    bool created = false;
    auto ring = fastmq::open_or_create_shm<LidarRing>(LIDAR_SHM_NAME, true, created);
    if (!ring) {
        std::cerr << "[LiDAR Pub] Failed to open/create SHM\n";
        return 1;
    }

    ring->writer_pid.store(getpid(), std::memory_order_release);
    std::cout << "[LiDAR Pub PID " << getpid() << "] Ready. Waiting 200ms for subscriber...\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    uint64_t cpu_t0 = process_cpu_time_ns();
    auto wall_t0 = std::chrono::steady_clock::now();
    auto next_tick = wall_t0;

    for (size_t i = 0; i < total_frames; ++i) {
        next_tick += std::chrono::microseconds(33'333); // 30 Hz
        std::this_thread::sleep_until(next_tick);

        LidarRing::ClaimedFrame frame{};
        if (ring->try_claim(CLOUD_BYTES, frame)) {
            // Write full 1.2 MB directly into shared memory arena (zero-copy)
            auto* pts = reinterpret_cast<float*>(frame.payload_ptr);
            for (size_t p = 0; p < NUM_POINTS * 3; p += 3) {
                pts[p]     = 1.25f;
                pts[p + 1] = -0.50f;
                pts[p + 2] = 3.10f;
            }
            ring->publish(frame, /*type=*/2, NUM_POINTS, 1, now_ns());
        } else {
            std::cerr << "[LiDAR Pub] Arena full (backpressure) at frame " << i << "\n";
        }
    }

    double wall_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall_t0).count();
    double cpu_pct = (static_cast<double>(process_cpu_time_ns() - cpu_t0) / (wall_sec * 1e9)) * 100.0;

    std::cout << std::fixed << std::setprecision(2)
              << "[LiDAR Pub PID " << getpid() << "] Published " << total_frames
              << " frames (1.2 MB each) in " << wall_sec << "s | Process CPU Load: " << cpu_pct << "%\n";
    return 0;
}

int run_subscriber(size_t total_frames, bool hybrid_sleep) {
    fastmq::ShmPtr<LidarRing> ring(nullptr);
    bool created = false;
    for (int i = 0; i < 200 && !ring; ++i) {
        ring = fastmq::open_or_create_shm<LidarRing>(LIDAR_SHM_NAME, false, created);
        if (!ring) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (!ring) {
        std::cerr << "[LiDAR Sub] Timed out waiting for SHM segment\n";
        return 1;
    }

    std::vector<uint64_t> latencies;
    latencies.reserve(total_frames);

    fastmq::FrameDescriptor desc{};
    const uint8_t* raw_ptr = nullptr;
    size_t received = 0;
    int idle_spins = 0;

    // Wait for first frame
    while (!ring->try_read(desc, raw_ptr)) {
        FASTMQ_CPU_RELAX();
    }
    uint64_t first_t = now_ns();
    latencies.push_back(first_t >= desc.timestamp_ns ? (first_t - desc.timestamp_ns) : 0);
    ring->release_read(desc);
    received = 1;

    uint64_t cpu_t0 = process_cpu_time_ns();
    auto wall_t0 = std::chrono::steady_clock::now();

    while (received < total_frames) {
        bool corrupted = false;
        if (ring->try_read(desc, raw_ptr, &corrupted)) {
            uint64_t t = now_ns();

            // Read all 100,000 points directly from shared memory (zero-copy)
            const auto* pts = reinterpret_cast<const float*>(raw_ptr);
            float sum_x = 0.0f;
            for (size_t i = 0; i < NUM_POINTS * 3; i += 3) {
                sum_x += pts[i];
            }
            volatile float sink = sum_x;
            (void)sink;

            latencies.push_back(t >= desc.timestamp_ns ? (t - desc.timestamp_ns) : 0);
            ring->release_read(desc);
            ++received;
            idle_spins = 0;
        } else if (corrupted) {
            std::cerr << "[LiDAR Sub] Corruption detected!\n";
            break;
        } else if (hybrid_sleep && ++idle_spins > 500) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } else {
            FASTMQ_CPU_RELAX();
        }
    }

    double wall_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall_t0).count();
    double cpu_pct = (static_cast<double>(process_cpu_time_ns() - cpu_t0) / (wall_sec * 1e9)) * 100.0;

    std::sort(latencies.begin(), latencies.end());
    double avg_us = (std::accumulate(latencies.begin(), latencies.end(), 0.0) / latencies.size()) / 1000.0;
    double p50_us = latencies[latencies.size() * 50 / 100] / 1000.0;
    double p99_us = latencies[latencies.size() * 99 / 100] / 1000.0;
    double max_us = latencies.back() / 1000.0;

    std::cout << "\n====================================================================\n"
              << " CROSS-PROCESS LIDAR REPORT @ 30 Hz (" << (hybrid_sleep ? "Hybrid Sleep" : "Busy-Spin") << ")\n"
              << "====================================================================\n"
              << std::fixed << std::setprecision(2)
              << "  Subscriber PID   : " << getpid() << "\n"
              << "  Frames Rx        : " << latencies.size() << " (1.20 MB/frame)\n"
              << "  Sub CPU Load     : " << cpu_pct << " % of 1 core\n"
              << "  IPC Latency Avg  : " << avg_us << " us\n"
              << "  IPC Latency p50  : " << p50_us << " us\n"
              << "  IPC Latency p99  : " << p99_us << " us\n"
              << "  IPC Latency Max  : " << max_us << " us\n"
              << "====================================================================\n";

    shm_unlink(LIDAR_SHM_NAME);
    return 0;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " --pub | --sub [--hybrid]\n";
        return 1;
    }
    std::string mode = argv[1];
    bool hybrid = (argc > 2 && std::string(argv[2]) == "--hybrid");
    constexpr size_t TOTAL_FRAMES = 90; // 3 seconds @ 30 Hz

    if (mode == "--pub") {
        shm_unlink(LIDAR_SHM_NAME);
        return run_publisher(TOTAL_FRAMES);
    } else if (mode == "--sub") {
        return run_subscriber(TOTAL_FRAMES, hybrid);
    }
    return 1;
}
