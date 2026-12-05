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

struct ImuMsg {
    double ax, ay, az;
    double gx, gy, gz;
    uint64_t seq;
    uint64_t send_ts_ns;
};

using ImuRing = fastmq::InlineRing<ImuMsg, 64>;
constexpr const char* IMU_SHM_NAME = "/fastmq_xproc_imu";

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

// Measures true OS process CPU time across the entire process
inline uint64_t process_cpu_time_ns() noexcept {
    struct timespec ts{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

int run_publisher(size_t total_msgs) {
    bool created = false;
    auto ring = fastmq::open_or_create_shm<ImuRing>(IMU_SHM_NAME, true, created);
    if (!ring) {
        std::cerr << "[IMU Pub] Failed to open/create SHM\n";
        return 1;
    }

    ring->writer_pid.store(getpid(), std::memory_order_release);
    std::cout << "[IMU Pub PID " << getpid() << "] Ready. Waiting 200ms for subscriber...\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    uint64_t cpu_t0 = process_cpu_time_ns();
    auto wall_t0 = std::chrono::steady_clock::now();
    auto next_tick = wall_t0;

    for (size_t i = 0; i < total_msgs; ++i) {
        next_tick += std::chrono::microseconds(1000); // 1000 Hz
        std::this_thread::sleep_until(next_tick);

        ImuMsg msg{0.01, -0.02, 9.81, 0.001, 0.002, -0.001, i, now_ns()};
        if (!ring->push(msg, std::chrono::milliseconds(50))) {
            std::cerr << "[IMU Pub] Backpressure timeout at seq " << i << "\n";
            break;
        }
    }

    double wall_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall_t0).count();
    double cpu_pct = (static_cast<double>(process_cpu_time_ns() - cpu_t0) / (wall_sec * 1e9)) * 100.0;

    std::cout << std::fixed << std::setprecision(2)
              << "[IMU Pub PID " << getpid() << "] Finished " << total_msgs
              << " msgs in " << wall_sec << "s | Process CPU Load: " << cpu_pct << "%\n";
    return 0;
}

int run_subscriber(size_t total_msgs, bool hybrid_sleep) {
    // Wait up to 2s for publisher to create the segment
    fastmq::ShmPtr<ImuRing> ring(nullptr);
    bool created = false;
    for (int i = 0; i < 200 && !ring; ++i) {
        ring = fastmq::open_or_create_shm<ImuRing>(IMU_SHM_NAME, false, created);
        if (!ring) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (!ring) {
        std::cerr << "[IMU Sub] Timed out waiting for SHM segment\n";
        return 1;
    }

    std::vector<uint64_t> latencies;
    latencies.reserve(total_msgs);

    ImuMsg msg{};
    size_t received = 0;
    int idle_spins = 0;

    // Wait for first message before starting CPU/wall timers
    while (!ring->try_pop(msg)) {
        FASTMQ_CPU_RELAX();
    }
    uint64_t first_t = now_ns();
    latencies.push_back(first_t >= msg.send_ts_ns ? (first_t - msg.send_ts_ns) : 0);
    received = 1;

    uint64_t cpu_t0 = process_cpu_time_ns();
    auto wall_t0 = std::chrono::steady_clock::now();

    while (received < total_msgs) {
        bool corrupted = false;
        if (ring->try_pop(msg, &corrupted)) {
            uint64_t t = now_ns();
            latencies.push_back(t >= msg.send_ts_ns ? (t - msg.send_ts_ns) : 0);
            ++received;
            idle_spins = 0;
        } else if (corrupted) {
            std::cerr << "[IMU Sub] Corruption detected!\n";
            break;
        } else if (hybrid_sleep && ++idle_spins > 200) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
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
              << " CROSS-PROCESS IMU REPORT @ 1000 Hz (" << (hybrid_sleep ? "Hybrid Sleep" : "Busy-Spin") << ")\n"
              << "====================================================================\n"
              << std::fixed << std::setprecision(2)
              << "  Subscriber PID   : " << getpid() << "\n"
              << "  Messages Rx      : " << latencies.size() << " (" << sizeof(ImuMsg) << " B)\n"
              << "  Sub CPU Load     : " << cpu_pct << " % of 1 core\n"
              << "  IPC Latency Avg  : " << avg_us << " us\n"
              << "  IPC Latency p50  : " << p50_us << " us\n"
              << "  IPC Latency p99  : " << p99_us << " us\n"
              << "  IPC Latency Max  : " << max_us << " us\n"
              << "====================================================================\n";

    shm_unlink(IMU_SHM_NAME);
    return 0;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " --pub | --sub [--hybrid]\n";
        return 1;
    }
    std::string mode = argv[1];
    bool hybrid = (argc > 2 && std::string(argv[2]) == "--hybrid");
    constexpr size_t TOTAL_MSGS = 3000; // 3 seconds @ 1000 Hz

    if (mode == "--pub") {
        shm_unlink(IMU_SHM_NAME);
        return run_publisher(TOTAL_MSGS);
    } else if (mode == "--sub") {
        return run_subscriber(TOTAL_MSGS, hybrid);
    }
    return 1;
}
