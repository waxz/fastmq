#pragma once

#include <cstdint>
#include <cstring>
#include <cstdio>
#include <iostream>
#include <pthread.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

constexpr const char* SHM_NAME = "/demo_robust_shm";

struct SharedPayload {
    int sequence_id;
    int balance_a;
    int balance_b; // Invariant: balance_a + balance_b must always equal 1000
    char status[64];
};

struct SharedRegion {
    pthread_mutex_t mutex;
    uint32_t magic;         // Identifies initialized memory
    uint32_t checksum;      // CRC32 of SharedPayload
    SharedPayload payload;
};

constexpr uint32_t SHM_MAGIC = 0x53484D31; // "SHM1"

// Standard CRC32 computation to verify payload integrity
inline uint32_t compute_crc32(const SharedPayload& data) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(&data);
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < sizeof(SharedPayload); ++i) {
        crc ^= bytes[i];
        for (int j = 0; j < 8; ++j) {
            crc = (crc >> 1) ^ (0xEDB88320 & -(crc & 1));
        }
    }
    return ~crc;
}

// Initializes a process-shared, crash-robust mutex inside shared memory
inline bool init_robust_mutex(pthread_mutex_t* mtx) {
    pthread_mutexattr_t attr;
    if (pthread_mutexattr_init(&attr) != 0) return false;
    
    // Allow mutex to be shared across independent processes
    pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    // Notify next locker with EOWNERDEAD if owner crashes while holding lock
    pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);

    int res = pthread_mutex_init(mtx, &attr);
    pthread_mutexattr_destroy(&attr);
    return res == 0;
}

// Helper to verify checksum integrity
inline bool is_payload_valid(const SharedRegion* region) {
    if (region->magic != SHM_MAGIC) return false;
    return compute_crc32(region->payload) == region->checksum;
}
