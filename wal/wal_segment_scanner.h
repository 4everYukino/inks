#ifndef WAL_SEGMENT_SCANNER_H
#define WAL_SEGMENT_SCANNER_H

#include "wal_common.h"
#include "wal_segment.h"

#include <vector>

namespace wal {

class WAL_Segment_Scanner
{
public:
    WAL_Segment_Scanner() = default;
    ~WAL_Segment_Scanner() = default;

    WAL_Segment_Scanner(const WAL_Segment_Scanner&) = delete;
    WAL_Segment_Scanner& operator=(const WAL_Segment_Scanner&) = delete;

    void reset(const WAL_Segment* segment,
               uint64_t file_limit_bytes,
               size_t buffer_bytes = 256 * 1024);

    Scan_Status next(uint64_t expected_min_lsn,
                     Record_Header& out_header,
                     std::vector<uint8_t>& out_payload);

    uint64_t last_valid_offset() const {
        return _last_valid_offset;
    }

private:
    bool read_exact_buffered(uint8_t* dst, size_t len);

private:
    const WAL_Segment* _segment = nullptr;

    uint64_t _file_limit_bytes = 0;
    uint64_t _file_offset = 0;

    uint64_t _last_valid_offset = 0;

    std::vector<uint8_t> _read_buff;
    size_t _buff_pos = 0;
    size_t _buff_len = 0;

    bool _finished = false;
    Scan_Status _terminal_status = Scan_Status::ok;
};

} // namespace: wal

#endif
