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

struct ImuMsg {
    double ax, ay, az;
    double gx, gy, gz;
    uint64_t seq;
    uint64_t send_ts_ns;
};

using ImuRing = fastmq::InlineRing<ImuMsg, 64>;
constexpr const char* IMU_SHM_NAME = "/fastmq_bench_imu";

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

void run_imu_bench(double duration_sec, bool hybrid_sleep) {
    constexpr double TARGET_HZ = 1000.0;
    const size_t total_msgs = static_cast<size_t>(TARGET_HZ * duration_sec);

    shm_unlink(IMU_SHM_NAME);
    bool created = false;
    auto ring = fastmq::open_or_create_shm<ImuRing>(IMU_SHM_NAME, true, created);
    if (!ring) {
        std::cerr << "Failed to open shared memory for IMU benchmark.\n";
        return;
    }

    std::atomic<bool> start{false};
    std::atomic<uint64_t> prod_cpu{0}, cons_cpu{0};
    std::vector<uint64_t> latencies;
    latencies.reserve(total_msgs);

    // Consumer thread
    std::thread consumer([&]() {
        while (!start.load(std::memory_order_acquire)) FASTMQ_CPU_RELAX();
        uint64_t c_start = thread_cpu_time_ns();

        ImuMsg msg{};
        size_t received = 0;
        int idle_spins = 0;

        while (received < total_msgs) {
            if (ring->try_pop(msg)) {
                uint64_t t = now_ns();
                latencies.push_back(t >= msg.send_ts_ns ? (t - msg.send_ts_ns) : 0);
                ++received;
                idle_spins = 0;
            } else if (hybrid_sleep && ++idle_spins > 200) {
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            } else {
                FASTMQ_CPU_RELAX();
            }
        }
        cons_cpu.store(thread_cpu_time_ns() - c_start, std::memory_order_relaxed);
    });

    // Producer thread (paced at 1000 Hz)
    std::thread producer([&]() {
        while (!start.load(std::memory_order_acquire)) FASTMQ_CPU_RELAX();
        uint64_t p_start = thread_cpu_time_ns();

        auto next_tick = std::chrono::steady_clock::now();
        for (size_t i = 0; i < total_msgs; ++i) {
            next_tick += std::chrono::microseconds(1000);
            std::this_thread::sleep_until(next_tick);
            ring->push(ImuMsg{0.01, -0.02, 9.81, 0.001, 0.002, -0.001, i, now_ns()});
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

    std::cout << "=== IMU InlineRing @ 1000 Hz (" << (hybrid_sleep ? "Hybrid Sleep" : "Busy-Spin") << ") ===\n"
              << std::fixed << std::setprecision(2)
              << "  Messages     : " << latencies.size() << " (" << sizeof(ImuMsg) << " B)\n"
              << "  Producer CPU : " << (static_cast<double>(prod_cpu.load()) / wall_ns * 100.0) << " %\n"
              << "  Consumer CPU : " << (static_cast<double>(cons_cpu.load()) / wall_ns * 100.0) << " %\n"
              << "  Latency Avg  : " << avg_us << " us | p50: " << p50_us
              << " us | p99: " << p99_us << " us | Max: " << max_us << " us\n\n";

    shm_unlink(IMU_SHM_NAME);
}

int main() {
    run_imu_bench(3.0, false); // Busy-Spin
    run_imu_bench(3.0, true);  // Hybrid Spin + Sleep
    return 0;
}
