#include "wal/wal_record_codec.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

using wal::Byte_View;
using wal::Record_Codec;
using wal::Record_Header;
using wal::record_header_wire_size;
using wal::record_magic;

TEST(WALRecordCodecTest, MatchesRFC3720CheckValue)
{
    // Standard Castagnoli CRC32C check value for ASCII "123456789".
    const char* input = "123456789";
    const auto* bytes = reinterpret_cast<const uint8_t*>(input);

    EXPECT_EQ(Record_Codec::crc32c_software(0, bytes, 9), 0xE3069283u);
    EXPECT_EQ(Record_Codec::crc32c_extend(0, bytes, 9), 0xE3069283u);
}

TEST(WALRecordCodecTest, HardwareAndSoftwareCRC32CParity)
{
    std::vector<uint8_t> data(4200);
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<uint8_t>((i * 131u + 17u) & 0xFFu);

    const size_t lengths[] = {0, 1, 2, 7, 8, 9, 15, 16, 31, 63, 64, 65, 255, 1024, 4099};
    for (size_t offset = 0; offset < 8; ++offset) {
        for (size_t len : lengths) {
            const uint8_t* ptr = data.data() + offset;
            const uint32_t sw = Record_Codec::crc32c_software(0, ptr, len);
            const uint32_t hw = Record_Codec::crc32c_extend(0, ptr, len);
            EXPECT_EQ(hw, sw) << "offset=" << offset << " len=" << len;
        }
    }

    // Verify incremental chaining matches one-shot calculation.
    const uint32_t full = Record_Codec::crc32c_extend(0, data.data(), 1000);
    uint32_t part = Record_Codec::crc32c_extend(0, data.data(), 13);
    part = Record_Codec::crc32c_extend(part, data.data() + 13, 387);
    part = Record_Codec::crc32c_extend(part, data.data() + 400, 600);
    EXPECT_EQ(part, full);
}

TEST(WALRecordCodecTest, HeaderWireEncodingPreserves64BitLSNAndLittleEndian)
{
    const std::string payload = "assertion_result_sat";
    const Byte_View view{
        reinterpret_cast<const uint8_t*>(payload.data()),
        payload.size()
    };

    const uint64_t high_lsn = 0x0123456789ABCDEFULL;
    const uint16_t flags = 0x1234u;

    const Record_Header hdr = Record_Codec::make_header(high_lsn, flags, view);
    EXPECT_EQ(hdr.length, payload.size());
    EXPECT_EQ(hdr.flags, flags);
    EXPECT_EQ(hdr.magic, record_magic);
    EXPECT_EQ(hdr.lsn, high_lsn);
    EXPECT_TRUE(Record_Codec::verify_checksum(hdr, view));

    uint8_t wire[record_header_wire_size] = {};
    Record_Codec::encode_header(hdr, wire);

    // Check explicit little-endian wire layout for flags, magic, and 64-bit lsn.
    EXPECT_EQ(wire[8], 0x34u);
    EXPECT_EQ(wire[9], 0x12u);
    EXPECT_EQ(wire[10], 0x4Cu); // 'L'
    EXPECT_EQ(wire[11], 0x57u); // 'W'
    EXPECT_EQ(wire[12], 0xEFu);
    EXPECT_EQ(wire[19], 0x01u);

    Record_Header decoded {};
    Record_Codec::decode_header(wire, decoded);
    EXPECT_EQ(decoded.crc32c, hdr.crc32c);
    EXPECT_EQ(decoded.length, hdr.length);
    EXPECT_EQ(decoded.flags, hdr.flags);
    EXPECT_EQ(decoded.magic, hdr.magic);
    EXPECT_EQ(decoded.lsn, high_lsn);
    EXPECT_TRUE(Record_Codec::verify_checksum(decoded, view));
}

TEST(WALRecordCodecTest, DetectsBitFlipsAndZeroHeader)
{
    Record_Header zero {};
    EXPECT_TRUE(Record_Codec::is_zero_header(zero));

    std::string payload = "hello_wal_checksum";
    Byte_View view{
        reinterpret_cast<const uint8_t*>(payload.data()),
        payload.size()
    };

    const Record_Header hdr = Record_Codec::make_header(42, 7, view);
    EXPECT_FALSE(Record_Codec::is_zero_header(hdr));
    EXPECT_TRUE(Record_Codec::verify_checksum(hdr, view));

    Record_Header bad = hdr;
    bad.crc32c ^= 1u;
    EXPECT_FALSE(Record_Codec::verify_checksum(bad, view));

    bad = hdr;
    bad.lsn ^= 1ULL << 40;
    EXPECT_FALSE(Record_Codec::verify_checksum(bad, view));

    bad = hdr;
    bad.flags ^= 1u;
    EXPECT_FALSE(Record_Codec::verify_checksum(bad, view));

    bad = hdr;
    bad.magic ^= 1u;
    EXPECT_FALSE(Record_Codec::verify_checksum(bad, view));

    std::string tampered = payload;
    tampered[5] ^= 0x80;
    const Byte_View bad_view{
        reinterpret_cast<const uint8_t*>(tampered.data()),
        tampered.size()
    };
    EXPECT_FALSE(Record_Codec::verify_checksum(hdr, bad_view));

    // Empty payload record should also checksum cleanly.
    const Byte_View empty_view{nullptr, 0};
    const Record_Header empty_hdr = Record_Codec::make_header(1, 0, empty_view);
    EXPECT_TRUE(Record_Codec::verify_checksum(empty_hdr, empty_view));
}
