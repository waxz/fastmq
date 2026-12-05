#include "fastmq_shm.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

using LidarRing = fastmq::ArenaRing<16, 64 * 1024 * 1024>; // 64 MB Arena
constexpr const char* LIDAR_SHM_NAME = "/fastmq_bench_lidar";

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

inline uint64_t thread_cpu_time_ns() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

void run_lidar_bench(double duration_sec, bool hybrid_sleep) {
    constexpr double TARGET_HZ = 30.0;
    constexpr size_t NUM_POINTS = 100'000; // 1.2 MB XYZ float32 cloud
    constexpr size_t CLOUD_BYTES = NUM_POINTS * sizeof(float) * 3;
    const size_t total_frames = static_cast<size_t>(TARGET_HZ * duration_sec);

    shm_unlink(LIDAR_SHM_NAME);
    bool created = false;
    auto ring = fastmq::open_or_create_shm<LidarRing>(LIDAR_SHM_NAME, true, created);
    if (!ring) {
        std::cerr << "Failed to open shared memory for LiDAR benchmark.\n";
        return;
    }

    std::atomic<bool> start{false};
    std::atomic<uint64_t> prod_cpu{0}, cons_cpu{0};
    std::vector<uint64_t> latencies;
    latencies.reserve(total_frames);

    // Consumer thread
    std::thread consumer([&]() {
        while (!start.load(std::memory_order_acquire)) FASTMQ_CPU_RELAX();
        uint64_t c_start = thread_cpu_time_ns();

        fastmq::FrameDescriptor desc{};
        const uint8_t* raw_ptr = nullptr;
        size_t received = 0;
        int idle_spins = 0;

        while (received < total_frames) {
            if (ring->try_read(desc, raw_ptr)) {
                uint64_t t = now_ns();

                // Read full 1.2 MB point cloud in-place (zero-copy)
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
            } else if (hybrid_sleep && ++idle_spins > 500) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
        cons_cpu.store(thread_cpu_time_ns() - c_start, std::memory_order_relaxed);
    });

    // Producer thread (paced at 30 Hz)
    std::thread producer([&]() {
        while (!start.load(std::memory_order_acquire)) FASTMQ_CPU_RELAX();
        uint64_t p_start = thread_cpu_time_ns();

        auto next_tick = std::chrono::steady_clock::now();
        for (size_t i = 0; i < total_frames; ++i) {
            next_tick += std::chrono::microseconds(33'333);
            std::this_thread::sleep_until(next_tick);

            LidarRing::ClaimedFrame frame{};
            if (ring->try_claim(CLOUD_BYTES, frame)) {
                auto* pts = reinterpret_cast<float*>(frame.payload_ptr);
                for (size_t p = 0; p < NUM_POINTS * 3; p += 3) {
                    pts[p]     = 1.25f;
                    pts[p + 1] = -0.50f;
                    pts[p + 2] = 3.10f;
                }
                ring->publish(frame, /*type=*/2, NUM_POINTS, 1, now_ns());
            }
        }
        prod_cpu.store(thread_cpu_time_ns() - p_start, std::memory_order_relaxed);
    });

    auto wall_t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();

    double wall_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall_t0).count();
    uint64_t wall_ns = static_cast<uint64_t>(wall_sec * 1e9);

    std::sort(latencies.begin(), latencies.end());
    double avg_us = (std::accumulate(latencies.begin(), latencies.end(), 0.0) / latencies.size()) / 1000.0;
    double p50_us = latencies[latencies.size() * 50 / 100] / 1000.0;
    double p99_us = latencies[latencies.size() * 99 / 100] / 1000.0;
    double max_us = latencies.back() / 1000.0;

    std::cout << "=== LiDAR ArenaRing @ 30 Hz (" << (hybrid_sleep ? "Hybrid Sleep" : "Busy-Spin") << ") ===\n"
              << std::fixed << std::setprecision(2)
              << "  Frames       : " << latencies.size() << " (" << (CLOUD_BYTES / (1024.0 * 1024.0)) << " MB/frame)\n"
              << "  Producer CPU : " << (static_cast<double>(prod_cpu.load()) / wall_ns * 100.0) << " %\n"
              << "  Consumer CPU : " << (static_cast<double>(cons_cpu.load()) / wall_ns * 100.0) << " %\n"
              << "  Latency Avg  : " << avg_us << " us | p50: " << p50_us
              << " us | p99: " << p99_us << " us | Max: " << max_us << " us\n\n";

    shm_unlink(LIDAR_SHM_NAME);
}

int main() {
    run_lidar_bench(3.0, false); // Busy-Spin
    run_lidar_bench(3.0, true);  // Hybrid Spin + Sleep
    return 0;
}
