// CRC32C: the checksum the build uses (hardware when available) must equal the portable software reference, which
// must be CRC32C (Castagnoli) -- builds with and without SSE4.2 / ARMv8 CRC must agree on every checksum.
#include <fastmq/fastmq.hpp>

#include <cstdio>
#include <cstring>
#include <random>
#include <vector>

int main() {
    int failures = 0;
    auto check = [&](bool ok, const char* what, size_t n) {
        if (!ok) {
            std::fprintf(stderr, "FAIL: %s (length %zu)\n", what, n);
            ++failures;
        }
    };
    const char* v = "123456789";
    check(fastmq::crc32c_bytes(v, 9) == 0xE3069283u, "CRC32C(\"123456789\") == 0xE3069283", 9);

    std::mt19937 rng(12345);
    std::vector<uint8_t> buf(300);
    for (auto& b : buf) b = static_cast<uint8_t>(rng());
    for (size_t off = 0; off < 8; ++off) {          // unaligned starts
        for (size_t n = 0; n + off <= buf.size(); ++n) {  // every tail length
            check(fastmq::crc32c_bytes(buf.data() + off, n) == ~fastmq::crc32c_sw(buf.data() + off, n),
                  "hardware == software", n);
        }
    }

    // big buffers: the 3-way interleaved path (SSE4.2) and its block boundaries, every alignment
    std::vector<uint8_t> big(65552 + 2 * 24576 + 64);
    for (auto& b : big) b = static_cast<uint8_t>(rng());
    const size_t big_lengths[] = {767, 768, 769, 775, 776, 1023, 1024, 1025, 1536, 1537, 2303, 2304, 4096, 4100,
                                  16384, 16400, 24575, 24576, 24577, 24583, 25344, 25345, 49152, 49920, 65536,
                                  65552, 65552 + 24576 + 7};
    for (size_t n : big_lengths) {
        for (size_t off = 0; off < 16; ++off) {
            check(fastmq::crc32c_bytes(big.data() + off, n) == ~fastmq::crc32c_sw(big.data() + off, n),
                  "hardware == software (large)", n);
        }
    }
    for (size_t n = 700; n <= 3000; n += 1) {  // every length across the first few 3-way rounds
        check(fastmq::crc32c_bytes(big.data() + (n % 8), n) == ~fastmq::crc32c_sw(big.data() + (n % 8), n),
              "hardware == software (700..3000)", n);
    }
    std::vector<uint8_t> zeros(65552, 0), ones(65552, 0xFF);  // degenerate contents
    check(fastmq::crc32c_bytes(zeros.data(), zeros.size()) == ~fastmq::crc32c_sw(zeros.data(), zeros.size()),
          "hardware == software (zeros)", zeros.size());
    check(fastmq::crc32c_bytes(ones.data(), ones.size()) == ~fastmq::crc32c_sw(ones.data(), ones.size()),
          "hardware == software (0xFF)", ones.size());

    fastmq::FrameDescriptor d{};
    d.arena_offset = 0x0123456789ABCDEFull;
    d.byte_length = 1234567;
    d.payload_type = 2;
    d.width = 640;
    d.height = 480;
    d.timestamp_ns = 1733450000123456789ull;
    check(fastmq::compute_crc32(d) == ~fastmq::crc32c_sw(reinterpret_cast<const uint8_t*>(&d), sizeof d),
          "compute_crc32(FrameDescriptor) == software over its bytes", sizeof d);
    struct Odd { uint8_t b[13]; } odd{};  // a tail of 5 bytes after one 8-byte chunk
    for (size_t i = 0; i < sizeof odd.b; ++i) odd.b[i] = static_cast<uint8_t>(i * 37 + 1);
    check(fastmq::compute_crc32(odd) == ~fastmq::crc32c_sw(odd.b, sizeof odd.b), "compute_crc32(13 bytes)", 13);

#if defined(__SSE4_2__)
    std::printf("path: SSE4.2 (3-way from %zu bytes)\n", fastmq::CRC32C_3WAY_MIN);
#elif defined(__ARM_FEATURE_CRC32)
    std::printf("path: ARMv8 CRC\n");
#else
    std::printf("path: software\n");
#endif
    std::printf(failures ? "crc32c_check FAILED\n" : "crc32c_check ok\n");
    return failures ? 1 : 0;
}
