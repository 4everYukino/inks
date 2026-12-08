#ifndef WAL_SEGMENT_H
#define WAL_SEGMENT_H

#include "wal_common.h"

#include <string>

namespace wal {

class WAL_Segment
{
public:
    WAL_Segment() = default;
    ~WAL_Segment();

    WAL_Segment(const WAL_Segment&) = delete;
    WAL_Segment& operator=(const WAL_Segment&) = delete;

    WAL_Segment(WAL_Segment&& other) noexcept;
    WAL_Segment& operator=(WAL_Segment&& other) noexcept;

public:
    Error_Code open(const std::string& path,
                    uint64_t segment_id,
                    bool read_only);

    // Single-writer batch append, via writev(2).
    Error_Code append_batch(const Record_View* records, size_t count);
    Error_Code sync_data();
    Error_Code truncate(uint64_t valid_size);

    // Lock-free concurrent point read, via pread(2).
    Error_Code pread_exact(uint64_t offset, Mutable_Byte_View out) const;

    int fd() const {
        return _fd;
    }

    uint64_t id() const {
        return _segment_id;
    }

    uint64_t write_offset() const {
        return _write_offset;
    }

    void close();

private:
    int _fd = -1;

    uint64_t _segment_id = 0;

    uint64_t _write_offset = 0;

    bool _read_only = false;
};

} // namespace: wal

#endif
