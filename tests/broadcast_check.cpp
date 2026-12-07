// Broadcast mode across processes, under stress: one publisher writes as fast as it can into a small ring (it laps
// the readers all the time), several forked subscribers read at once. Every subscriber must see
//  - only whole messages: each payload byte equals its message number's low byte (a torn copy would mix two), and no
//    corrupted flag (the sequence check catches an overwrite during the copy before the checksum has to);
//  - messages in order, none twice;
//  - every message accounted for: read + dropped == published.
// A second round with a large ring and a paced publisher: every subscriber reads every message (nothing dropped).
// Exit 0 when all pass.
#include "fastmq_node_publisher.hpp"
#include "fastmq_node_subscriber.hpp"
#include "fastmq_blob.hpp"

#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

using Msg = fastmq::Blob<256>;

template <size_t Cap>
int reader(const std::string& topic, uint64_t n, int ready_fd) {
    fastmq::NodeOptions o;
    o.policy = fastmq::WaitPolicy::BusySpin;
    o.connect_timeout = std::chrono::milliseconds(5000);
    fastmq::InlineSubscriber<Msg, Cap> sub(topic, o);  // the publisher made the segment: cursor at its start
    if (!sub.broadcast()) return 10;
    char c = 1;
    if (write(ready_fd, &c, 1) != 1) return 11;
    close(ready_fd);
    Msg m{};
    uint64_t got = 0, last = 0, torn = 0, corrupt = 0, order = 0;
    bool first = true;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (std::chrono::steady_clock::now() < deadline) {
        bool corrupted = false;
        if (!sub.try_receive(m, &corrupted)) {
            if (corrupted) ++corrupt;
            continue;
        }
        uint64_t k;
        std::memcpy(&k, m.data, 8);
        for (size_t i = 8; i < m.size; ++i) {
            if (m.data[i] != static_cast<uint8_t>(k)) {
                ++torn;
                break;
            }
        }
        if (!first && k <= last) ++order;
        first = false;
        last = k;
        ++got;
        if (k == n - 1) break;
    }
    const bool ok = torn == 0 && corrupt == 0 && order == 0 && last == n - 1 && got + sub.dropped() == n;
    std::printf("  reader %d: read %llu, dropped %llu, torn %llu, corrupted %llu, out of order %llu: %s\n", getpid(),
                (unsigned long long)got, (unsigned long long)sub.dropped(), (unsigned long long)torn,
                (unsigned long long)corrupt, (unsigned long long)order, ok ? "ok" : "FAIL");
    return ok ? 0 : 1;
}

template <size_t Cap>
bool round(const char* name, const std::string& topic, uint64_t n, int readers) {
    std::printf("%s: ring %zu, %d subscribers, %llu messages\n", name, Cap, readers, (unsigned long long)n);
    std::fflush(stdout);
    shm_unlink(topic.c_str());
    fastmq::NodeOptions po;
    po.broadcast = true;
    po.unlink_on_exit = true;
    fastmq::InlinePublisher<Msg, Cap> pub(topic, po);
    int fds[2];
    if (pipe(fds) != 0) return false;
    std::vector<pid_t> kids;
    for (int i = 0; i < readers; ++i) {
        pid_t p = fork();
        if (p == 0) {
            close(fds[0]);
            const int rc = reader<Cap>(topic, n, fds[1]);
            std::fflush(stdout);
            _exit(rc);
        }
        kids.push_back(p);
    }
    close(fds[1]);
    for (int i = 0; i < readers; ++i) {
        char c;
        if (read(fds[0], &c, 1) != 1) return false;
    }
    close(fds[0]);
    Msg m{};
    m.size = 256;
    const auto t0 = std::chrono::steady_clock::now();
    for (uint64_t k = 0; k < n; ++k) {
        std::memcpy(m.data, &k, 8);
        std::memset(m.data + 8, static_cast<uint8_t>(k), 248);
        if (!pub.publish(m)) {
            std::printf("  publish %llu refused\n", (unsigned long long)k);
            return false;
        }
    }
    const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    std::printf("  published in %.3f s (%.2f M msg/s)\n", s, n / s / 1e6);
    bool ok = true;
    for (pid_t p : kids) {
        int st = 0;
        waitpid(p, &st, 0);
        ok &= WIFEXITED(st) && WEXITSTATUS(st) == 0;
    }
    return ok;
}

// a ring larger than the burst between the publisher's pauses: no subscriber falls a ring behind, none drops
template <size_t Cap>
bool lossless_round(const std::string& topic, uint64_t n, int readers) {
    std::printf("Lossless (paced, ring %zu): every subscriber reads every message\n", Cap);
    std::fflush(stdout);
    shm_unlink(topic.c_str());
    fastmq::NodeOptions po;
    po.broadcast = true;
    po.unlink_on_exit = true;
    fastmq::InlinePublisher<Msg, Cap> pub(topic, po);
    int fds[2], res[2];
    if (pipe(fds) != 0 || pipe(res) != 0) return false;
    std::vector<pid_t> kids;
    for (int i = 0; i < readers; ++i) {
        pid_t p = fork();
        if (p == 0) {
            close(fds[0]);
            close(res[0]);
            fastmq::NodeOptions o;
            o.connect_timeout = std::chrono::milliseconds(5000);
            fastmq::InlineSubscriber<Msg, Cap> sub(topic, o);
            char c = 1;
            if (write(fds[1], &c, 1) != 1) _exit(11);
            Msg m{};
            uint64_t expect = 0;
            while (expect < n && sub.receive(m, std::chrono::milliseconds(5000))) {
                uint64_t k;
                std::memcpy(&k, m.data, 8);
                if (k != expect) break;
                ++expect;
            }
            std::printf("  reader %d: %llu of %llu in order, dropped %llu\n", getpid(), (unsigned long long)expect,
                        (unsigned long long)n, (unsigned long long)sub.dropped());
            std::fflush(stdout);
            _exit(expect == n && sub.dropped() == 0 ? 0 : 1);
        }
        kids.push_back(p);
    }
    close(fds[1]);
    for (int i = 0; i < readers; ++i) {
        char c;
        if (read(fds[0], &c, 1) != 1) return false;
    }
    Msg m{};
    m.size = 64;
    for (uint64_t k = 0; k < n; ++k) {
        std::memcpy(m.data, &k, 8);
        pub.publish(m);
        if (k % 256 == 255) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    bool ok = true;
    for (pid_t p : kids) {
        int st = 0;
        waitpid(p, &st, 0);
        ok &= WIFEXITED(st) && WEXITSTATUS(st) == 0;
    }
    return ok;
}

int main() {
    const std::string topic = "/fastmq_broadcast_check_" + std::to_string(getpid());
    bool ok = true;
    ok &= round<4>("Stress (ring 4: lapped all the time)", topic, 2'000'000, 4);
    ok &= round<64>("Stress (ring 64)", topic, 2'000'000, 3);
    ok &= lossless_round<1024>(topic, 100'000, 4);
    std::printf("%s\n", ok ? "PASS" : "FAIL");
    return ok ? 0 : 1;
}
