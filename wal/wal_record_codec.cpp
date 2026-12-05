#include "wal_record_codec.h"

#include <array>
#include <cstring>

#if defined(__SSE4_2__) && defined(__x86_64__)
#include <nmmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif

namespace wal {

static constexpr uint32_t crc32c_poly_reflected = 0x82F63B78u;

static constexpr std::array<uint32_t, 256> make_crc32c_table() noexcept
{
    std::array<uint32_t, 256> table {};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int bit = 0; bit < 8; ++bit) {
            if ((c & 1u) != 0u)
                c = (c >> 1) ^ crc32c_poly_reflected;
            else
                c >>= 1;
        }
        table[i] = c;
    }

    return table;
}

static constexpr std::array<uint32_t, 256> crc32c_table = make_crc32c_table();

static inline void put_le16(uint8_t* dst, uint16_t v) noexcept
{
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
}

static inline void put_le32(uint8_t* dst, uint32_t v) noexcept
{
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
}

static inline void put_le64(uint8_t* dst, uint64_t v) noexcept
{
    dst[0] = static_cast<uint8_t>(v & 0xFFu);
    dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
    dst[4] = static_cast<uint8_t>((v >> 32) & 0xFFu);
    dst[5] = static_cast<uint8_t>((v >> 40) & 0xFFu);
    dst[6] = static_cast<uint8_t>((v >> 48) & 0xFFu);
    dst[7] = static_cast<uint8_t>((v >> 56) & 0xFFu);
}

static inline uint16_t get_le16(const uint8_t* src) noexcept
{
    return static_cast<uint16_t>(
        static_cast<uint16_t>(src[0]) |
        (static_cast<uint16_t>(src[1]) << 8));
}

static inline uint32_t get_le32(const uint8_t* src) noexcept
{
    return static_cast<uint32_t>(src[0]) |
           (static_cast<uint32_t>(src[1]) << 8) |
           (static_cast<uint32_t>(src[2]) << 16) |
           (static_cast<uint32_t>(src[3]) << 24);
}

static inline uint64_t get_le64(const uint8_t* src) noexcept
{
    return static_cast<uint64_t>(src[0]) |
           (static_cast<uint64_t>(src[1]) << 8) |
           (static_cast<uint64_t>(src[2]) << 16) |
           (static_cast<uint64_t>(src[3]) << 24) |
           (static_cast<uint64_t>(src[4]) << 32) |
           (static_cast<uint64_t>(src[5]) << 40) |
           (static_cast<uint64_t>(src[6]) << 48) |
           (static_cast<uint64_t>(src[7]) << 56);
}

#if defined(__SSE4_2__) && defined(__x86_64__)

static uint32_t crc32c_hw_sse42(uint32_t init_crc, const uint8_t* data, size_t size) noexcept
{
    uint64_t crc = static_cast<uint64_t>(~init_crc);
    const uint8_t* p = data;
    size_t rem = size;

    while (rem >= sizeof(uint64_t)) {
        uint64_t word = 0;
        std::memcpy(&word, p, sizeof(uint64_t));
        crc = _mm_crc32_u64(crc, word);
        p += sizeof(uint64_t);
        rem -= sizeof(uint64_t);
    }

    uint32_t crc32 = static_cast<uint32_t>(crc);
    while (rem > 0) {
        crc32 = _mm_crc32_u8(crc32, *p);
        ++p;
        --rem;
    }

    return ~crc32;
}

#elif defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))

__attribute__((target("sse4.2")))
static uint32_t crc32c_hw_sse42(uint32_t init_crc, const uint8_t* data, size_t size) noexcept
{
    uint64_t crc = static_cast<uint64_t>(~init_crc);
    const uint8_t* p = data;
    size_t rem = size;

    while (rem >= sizeof(uint64_t)) {
        uint64_t word = 0;
        std::memcpy(&word, p, sizeof(uint64_t));
        crc = __builtin_ia32_crc32di(crc, word);
        p += sizeof(uint64_t);
        rem -= sizeof(uint64_t);
    }

    uint32_t crc32 = static_cast<uint32_t>(crc);
    while (rem > 0) {
        crc32 = __builtin_ia32_crc32qi(crc32, *p);
        ++p;
        --rem;
    }

    return ~crc32;
}

static bool cpu_supports_sse42() noexcept
{
    static const bool supported = (__builtin_cpu_supports("sse4.2") != 0);
    return supported;
}

#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)

static uint32_t crc32c_hw_arm64(uint32_t init_crc, const uint8_t* data, size_t size) noexcept
{
    uint32_t crc = ~init_crc;
    const uint8_t* p = data;
    size_t rem = size;

    while (rem >= sizeof(uint64_t)) {
        uint64_t word = 0;
        std::memcpy(&word, p, sizeof(uint64_t));
        crc = __crc32cd(crc, word);
        p += sizeof(uint64_t);
        rem -= sizeof(uint64_t);
    }

    while (rem > 0) {
        crc = __crc32cb(crc, *p);
        ++p;
        --rem;
    }

    return ~crc;
}

#endif

// Encodes the header fields covered by CRC32C: length, flags, magic, lsn (16 bytes).
static inline void encode_header_crc_body(const Record_Header& header, uint8_t* out16) noexcept
{
    put_le32(out16 + 0, header.length);
    put_le16(out16 + 4, header.flags);
    put_le16(out16 + 6, header.magic);
    put_le64(out16 + 8, header.lsn);
}

uint32_t Record_Codec::crc32c_software(uint32_t init_crc, const uint8_t* data, size_t size)
{
    if (data == nullptr || size == 0)
        return init_crc;

    uint32_t crc = ~init_crc;
    for (size_t i = 0; i < size; ++i)
        crc = crc32c_table[(crc ^ data[i]) & 0xFFu] ^ (crc >> 8);

    return ~crc;
}

uint32_t Record_Codec::crc32c_extend(uint32_t init_crc, const uint8_t* data, size_t size)
{
    if (data == nullptr || size == 0)
        return init_crc;

#if defined(__SSE4_2__) && defined(__x86_64__)
    return crc32c_hw_sse42(init_crc, data, size);
#elif defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
    if (cpu_supports_sse42())
        return crc32c_hw_sse42(init_crc, data, size);

    return crc32c_software(init_crc, data, size);
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    return crc32c_hw_arm64(init_crc, data, size);
#else
    return crc32c_software(init_crc, data, size);
#endif
}

uint32_t Record_Codec::compute_crc32c(const Record_Header& header, Byte_View payload)
{
    uint8_t body[record_header_wire_size - sizeof(uint32_t)];
    encode_header_crc_body(header, body);

    uint32_t crc = crc32c_extend(0, body, sizeof(body));
    if (payload.data != nullptr && payload.size > 0)
        crc = crc32c_extend(crc, payload.data, payload.size);

    return crc;
}

Record_Header Record_Codec::make_header(uint64_t lsn, uint16_t flags, Byte_View payload)
{
    Record_Header header {};
    header.lsn = lsn;
    header.flags = flags;
    header.length = static_cast<uint32_t>(payload.size);
    header.magic = record_magic;
    header.crc32c = compute_crc32c(header, payload);
    return header;
}

bool Record_Codec::is_zero_header(const Record_Header& header)
{
    return header.crc32c == 0 &&
           header.length == 0 &&
           header.flags == 0 &&
           header.magic == 0 &&
           header.lsn == 0;
}

bool Record_Codec::verify_checksum(const Record_Header& header, Byte_View payload)
{
    if (header.magic != record_magic)
        return false;

    if (header.length != payload.size)
        return false;

    if (payload.data == nullptr && payload.size > 0)
        return false;

    return compute_crc32c(header, payload) == header.crc32c;
}

void Record_Codec::encode_header(const Record_Header& header, uint8_t* out)
{
    put_le32(out + 0, header.crc32c);
    encode_header_crc_body(header, out + sizeof(uint32_t));
}

void Record_Codec::decode_header(const uint8_t* in, Record_Header& out)
{
    out.crc32c = get_le32(in + 0);
    out.length = get_le32(in + 4);
    out.flags = get_le16(in + 8);
    out.magic = get_le16(in + 10);
    out.lsn = get_le64(in + 12);
}

} // namespace: wal
