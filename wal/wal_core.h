#ifndef WAL_CORE_H
#define WAL_CORE_H

#include "wal_common.h"
#include "wal_segment.h"
#include "wal_segment_scanner.h"

#include <atomic>
#include <vector>

namespace wal {

class WAL_Core
{
public:
    WAL_Core() = default;
    ~WAL_Core();

    WAL_Core(const WAL_Core&) = delete;
    WAL_Core& operator=(const WAL_Core&) = delete;

    Error_Code open(const WAL_Options& options);

    bool is_open() const;

    // Single-threaded batch append; writes starting LSN to `out_first_lsn`.
    Error_Code append_batch(const Byte_View* payloads,
                            size_t cnt,
                            bool sync,
                            uint64_t* out_first_lsn);

    // Flushes the current active segment via fdatasync(2) and advances committed_lsn.
    Error_Code sync_active_segment();

    // Lock-free point read across existing segments (verifies record header and CRC32C).
    Error_Code read_at(const Record_Location& location,
                       Mutable_Byte_View out) const;

    // Deletes obsolete segments whose ID is strictly less than `min_keep_segment_id`.
    Error_Code purge_segments_before(uint64_t min_keep_segment_id);

    // Replays all valid records in order; truncates torn tail on the active segment.
    // Visitor signature: bool(const Record_View& record) -> return false to stop early.
    template <typename Visitor>
    Error_Code replay(Visitor&& visitor);

    uint64_t committed_lsn() const;

    void close();

private:
    Error_Code rotate_segment();

    Error_Code truncate_active_tail(WAL_Segment& seg, uint64_t valid_size);

    Error_Code sync_parent_dir() const;

    Error_Code check_or_write_meta(bool has_existing_segments) const;

    Error_Code write_meta_atomic(const std::string& fingerprint) const;

    Error_Code verify_meta_file(const std::string& expected_fingerprint) const;

private:
    bool _is_open = false;

    WAL_Options _options;

    std::vector<WAL_Segment> _segments;
    uint64_t _next_lsn = 1;
    std::atomic<uint64_t> _committed_lsn {0};
};

template <typename Visitor>
Error_Code WAL_Core::replay(Visitor&& visitor)
{
    if (!_is_open)
        return Error_Code::not_open;

    uint64_t expected_min_lsn = 1;
    uint64_t last_lsn = 0;

    WAL_Segment_Scanner scanner;
    std::vector<uint8_t> payload_buf;

    for (size_t i = 0; i < _segments.size(); ++i) {
        const bool is_last_segment = (i + 1 == _segments.size());
        WAL_Segment& seg = _segments[i];
        scanner.reset(&seg, seg.write_offset());

        while (true) {
            const uint64_t record_offset = scanner.last_valid_offset();
            Record_Header header {};
            const Scan_Status st = scanner.next(expected_min_lsn, header, payload_buf);

            if (st == Scan_Status::ok) {
                last_lsn = header.lsn;
                expected_min_lsn = header.lsn + 1;

                const Record_View view{
                    header.lsn,
                    header.flags,
                    Byte_View{
                        payload_buf.empty() ? nullptr : payload_buf.data(),
                        payload_buf.size()
                    },
                    Record_Location{seg.id(), record_offset, header.length}
                };

                if (!visitor(view))
                    return Error_Code::ok;

                continue;
            }

            if (st == Scan_Status::eof) {
                // If the active segment terminated at a zero-sentinel before EOF,
                // truncate so new appends do not land behind the sentinel.
                if (is_last_segment && scanner.last_valid_offset() < seg.write_offset()) {
                    const Error_Code err = truncate_active_tail(seg, scanner.last_valid_offset());
                    if (err != Error_Code::ok)
                        return err;
                }

                break;
            }

            if (st == Scan_Status::truncated_tail) {
                if (!is_last_segment)
                    return Error_Code::corrupted;

                const Error_Code err = truncate_active_tail(seg, scanner.last_valid_offset());
                if (err != Error_Code::ok)
                    return err;

                break;
            }

            if (st == Scan_Status::corrupted_data)
                return Error_Code::corrupted;

            return Error_Code::io_error;
        }
    }

    _next_lsn = last_lsn + 1;
    _committed_lsn.store(last_lsn, std::memory_order_release);
    return Error_Code::ok;
}

} // namespace: wal

#endif
