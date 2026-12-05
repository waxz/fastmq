#pragma once

// A fixed-capacity byte message for InlineRing: what the Python binding (python/fastmq) sends and receives.
// A C++ node that talks to a Python node uses the same type, e.g.
//
//     fastmq::InlinePublisher<fastmq::Blob<256>, 64> pub("/joint_cmd");   // Python: fastmq.Publisher("/joint_cmd", 256, 64)
//
// `size` bytes of `data` are the payload; `type` and `timestamp_ns` are the sender's (the binding stamps
// CLOCK_MONOTONIC nanoseconds, the clock of Python's time.monotonic_ns(), when none is given).

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace fastmq {

template <size_t N>
struct Blob {
    static_assert(N > 0, "Blob capacity must be positive");
    static constexpr size_t capacity = N;

    uint32_t size;          // payload bytes used (<= N)
    uint32_t type;          // user-defined message type
    uint64_t timestamp_ns;  // sender's timestamp
    uint8_t data[N];
};

static_assert(std::is_trivially_copyable_v<Blob<64>>, "Blob must be trivially copyable");
static_assert(offsetof(Blob<64>, data) == 16, "Blob header is 16 bytes");

} // namespace fastmq
