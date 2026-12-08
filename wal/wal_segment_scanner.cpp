#include "wal_segment_scanner.h"

#include "wal_record_codec.h"

#include <algorithm>
#include <cstring>
#include <fcntl.h>

namespace wal {

void WAL_Segment_Scanner::reset(const WAL_Segment* segment,
                                uint64_t file_limit_bytes,
                                size_t buffer_bytes)
{
    _segment = segment;
    _file_limit_bytes = file_limit_bytes;
    _file_offset = 0;
    _last_valid_offset = 0;
    _buff_pos = 0;
    _buff_len = 0;
    _finished = false;
    _terminal_status = Scan_Status::ok;

    const size_t target_cap = std::max<size_t>(buffer_bytes, record_header_wire_size);
    if (_read_buff.size() != target_cap)
        _read_buff.resize(target_cap);

    if (_segment != nullptr && _segment->fd() >= 0 && _file_limit_bytes > 0) {
        (void)::posix_fadvise(
            _segment->fd(),
            0,
            static_cast<off_t>(_file_limit_bytes),
            POSIX_FADV_SEQUENTIAL);
    }
}

bool WAL_Segment_Scanner::read_exact_buffered(uint8_t* dst, size_t len)
{
    while (len > 0) {
        const size_t avail = _buff_len - _buff_pos;
        if (avail > 0) {
            const size_t take = std::min(avail, len);
            std::memcpy(dst, _read_buff.data() + _buff_pos, take);
            _buff_pos += take;
            dst += take;
            len -= take;
            continue;
        }

        // Buffer is exhausted; logical cursor equals `_file_offset`.
        const uint64_t file_rem = _file_limit_bytes - _file_offset;
        if (len > file_rem)
            return false;

        // Bypass the internal sliding buffer for large payloads to avoid double copying.
        if (len >= _read_buff.size()) {
            const Error_Code err = _segment->pread_exact(
                _file_offset, Mutable_Byte_View{dst, len});
            if (err != Error_Code::ok)
                return false;

            _file_offset += len;
            _buff_pos = 0;
            _buff_len = 0;
            return true;
        }

        const size_t to_read = static_cast<size_t>(
            std::min<uint64_t>(_read_buff.size(), file_rem));
        const Error_Code err = _segment->pread_exact(
            _file_offset, Mutable_Byte_View{_read_buff.data(), to_read});
        if (err != Error_Code::ok)
            return false;

        _file_offset += to_read;
        _buff_pos = 0;
        _buff_len = to_read;
    }

    return true;
}

Scan_Status WAL_Segment_Scanner::next(uint64_t expected_min_lsn,
                                      Record_Header& out_header,
                                      std::vector<uint8_t>& out_payload)
{
    if (_finished)
        return _terminal_status;

    auto finish = [this](Scan_Status st) noexcept -> Scan_Status {
        _finished = true;
        _terminal_status = st;
        return st;
    };

    if (_segment == nullptr || _segment->fd() < 0)
        return finish(Scan_Status::io_error);

    const uint64_t record_start = _last_valid_offset;
    if (record_start >= _file_limit_bytes)
        return finish(Scan_Status::eof);

    const uint64_t remaining = _file_limit_bytes - record_start;
    if (remaining < record_header_wire_size)
        return finish(Scan_Status::truncated_tail);

    uint8_t hdr_buf[record_header_wire_size];
    if (!read_exact_buffered(hdr_buf, record_header_wire_size))
        return finish(Scan_Status::io_error);

    Record_Header header {};
    Record_Codec::decode_header(hdr_buf, header);

    // All-zero sentinel header marks a clean EOF (e.g., preallocated zero tail).
    if (Record_Codec::is_zero_header(header))
        return finish(Scan_Status::eof);

    if (header.magic != record_magic)
        return finish(Scan_Status::corrupted_data);

    if (header.lsn == 0 || header.lsn < expected_min_lsn)
        return finish(Scan_Status::corrupted_data);

    const uint64_t remaining_after_hdr = remaining - record_header_wire_size;
    if (header.length > remaining_after_hdr)
        return finish(Scan_Status::truncated_tail);

    out_payload.resize(header.length);
    if (header.length > 0 && !read_exact_buffered(out_payload.data(), header.length))
        return finish(Scan_Status::io_error);

    const uint64_t record_end = record_start + record_header_wire_size + header.length;
    const Byte_View payload_view{
        out_payload.empty() ? nullptr : out_payload.data(),
        out_payload.size()
    };

    if (!Record_Codec::verify_checksum(header, payload_view)) {
        // Only a CRC failure on the record ending right at EOF is treated as a torn tail;
        // any CRC failure before EOF indicates fatal mid-file corruption.
        if (record_end == _file_limit_bytes)
            return finish(Scan_Status::truncated_tail);

        return finish(Scan_Status::corrupted_data);
    }

    _last_valid_offset = record_end;
    out_header = header;
    return Scan_Status::ok;
}

} // namespace: wal
