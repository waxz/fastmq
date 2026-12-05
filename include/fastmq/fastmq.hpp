#pragma once

// Core lock-free ring buffers, hardware CRC32C, and POSIX SHM management
#include "fastmq_shm.hpp"

// Shared configuration options and polling policies
#include "fastmq_node_common.hpp"

// High-level Publisher and Subscriber wrappers
#include "fastmq_node_publisher.hpp"
#include "fastmq_node_subscriber.hpp"

namespace fastmq {

constexpr int VERSION_MAJOR = 1;
constexpr int VERSION_MINOR = 0;
constexpr int VERSION_PATCH = 0;

// Convenient default aliases for large zero-copy sensor streams (16 slots, 64 MB arena)
using DefaultArenaPublisher  = ArenaPublisher<16, 64 * 1024 * 1024>;
using DefaultArenaSubscriber = ArenaSubscriber<16, 64 * 1024 * 1024>;

} // namespace fastmq
