#ifndef WAL_RECORD_CODEC_H
#define WAL_RECORD_CODEC_H

#include "wal_common.h"

namespace wal {

class Record_Codec
{
public:
    Record_Codec() = delete;
    ~Record_Codec() = default;

    // Computes CRC32C incrementally over raw bytes (initial crc = 0).
    static uint32_t crc32c_extend(uint32_t init_crc, const uint8_t* data, size_t size);

    // Pure software CRC32C fallback (exposed for hardware/software parity testing).
    static uint32_t crc32c_software(uint32_t init_crc, const uint8_t* data, size_t size);

    static uint32_t compute_crc32c(const Record_Header& header, Byte_View payload);

    static Record_Header make_header(uint64_t lsn, uint16_t flags, Byte_View payload);

    static bool is_zero_header(const Record_Header& header);

    static bool verify_checksum(const Record_Header& header, Byte_View payload);

    // Little-endian wire encoding/decoding for the 20-byte record header.
    static void encode_header(const Record_Header& header, uint8_t* out);

    static void decode_header(const uint8_t* in, Record_Header& out);
};

} // namespace: wal

#endif
