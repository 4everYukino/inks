#include "wal_segment.h"

#include "wal_record_codec.h"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <fcntl.h>
#include <limits>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>
#include <vector>

namespace wal {

#ifdef IOV_MAX
static constexpr size_t max_iov_per_writev = static_cast<size_t>(IOV_MAX);
#else
static constexpr size_t max_iov_per_writev = 1024;
#endif

static constexpr size_t stack_batch_limit = 64;

static int open_retry_eintr(const char* path, int flags, mode_t mode) noexcept
{
    int fd = -1;
    do {
        fd = ::open(path, flags, mode);
    } while (fd < 0 && errno == EINTR);

    return fd;
}

static int ftruncate_retry_eintr(int fd, off_t size) noexcept
{
    int rc = -1;
    do {
        rc = ::ftruncate(fd, size);
    } while (rc != 0 && errno == EINTR);

    return rc;
}

static int fdatasync_retry_eintr(int fd) noexcept
{
    int rc = -1;
    do {
        rc = ::fdatasync(fd);
    } while (rc != 0 && errno == EINTR);

    return rc;
}

WAL_Segment::~WAL_Segment()
{
    close();
}

WAL_Segment::WAL_Segment(WAL_Segment&& other) noexcept
    : _fd(other._fd),
      _segment_id(other._segment_id),
      _write_offset(other._write_offset),
      _read_only(other._read_only)
{
    other._fd = -1;
    other._segment_id = 0;
    other._write_offset = 0;
    other._read_only = false;
}

WAL_Segment& WAL_Segment::operator=(WAL_Segment&& other) noexcept
{
    if (this == &other)
        return *this;

    close();

    _fd = other._fd;
    _segment_id = other._segment_id;
    _write_offset = other._write_offset;
    _read_only = other._read_only;

    other._fd = -1;
    other._segment_id = 0;
    other._write_offset = 0;
    other._read_only = false;
    return *this;
}

Error_Code WAL_Segment::open(const std::string& path,
                             uint64_t segment_id,
                             bool read_only)
{
    if (path.empty())
        return Error_Code::invalid_arg;

    close();

    const int flags = read_only
        ? (O_RDONLY | O_CLOEXEC)
        : (O_RDWR | O_CREAT | O_CLOEXEC);

    const int fd = open_retry_eintr(path.c_str(), flags, 0644);
    if (fd < 0)
        return Error_Code::io_error;

    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
        ::close(fd);
        return Error_Code::io_error;
    }

    // Position the kernel file offset at EOF so subsequent writev(2) calls
    // append exactly at `_write_offset`.
    if (!read_only && ::lseek(fd, st.st_size, SEEK_SET) < 0) {
        ::close(fd);
        return Error_Code::io_error;
    }

    _fd = fd;
    _segment_id = segment_id;
    _write_offset = static_cast<uint64_t>(st.st_size);
    _read_only = read_only;
    return Error_Code::ok;
}

Error_Code WAL_Segment::append_batch(const Record_View* records, size_t count)
{
    if (_fd < 0)
        return Error_Code::not_open;

    if (_read_only)
        return Error_Code::invalid_arg;

    if (records == nullptr && count > 0)
        return Error_Code::invalid_arg;

    if (count == 0)
        return Error_Code::ok;

    uint64_t total_bytes = 0;
    for (size_t i = 0; i < count; ++i) {
        if (records[i].payload.data == nullptr && records[i].payload.size > 0)
            return Error_Code::invalid_arg;

        if (records[i].payload.size > std::numeric_limits<uint32_t>::max())
            return Error_Code::invalid_arg;

        total_bytes += record_header_wire_size + records[i].payload.size;
    }

    // Use stack storage on the common hot path to avoid heap allocations.
    uint8_t stack_headers[stack_batch_limit * record_header_wire_size];
    struct iovec stack_iovs[stack_batch_limit * 2];

    std::vector<uint8_t> heap_headers;
    std::vector<struct iovec> heap_iovs;

    uint8_t* hdr_buf = stack_headers;
    struct iovec* iovs = stack_iovs;

    if (count > stack_batch_limit) {
        heap_headers.resize(count * record_header_wire_size);
        heap_iovs.resize(count * 2);
        hdr_buf = heap_headers.data();
        iovs = heap_iovs.data();
    }

    size_t iov_count = 0;
    for (size_t i = 0; i < count; ++i) {
        uint8_t* hdr_dst = hdr_buf + (i * record_header_wire_size);
        const Record_Header header = Record_Codec::make_header(
            records[i].lsn, records[i].flags, records[i].payload);
        Record_Codec::encode_header(header, hdr_dst);

        iovs[iov_count].iov_base = hdr_dst;
        iovs[iov_count].iov_len = record_header_wire_size;
        ++iov_count;

        if (records[i].payload.size > 0) {
            iovs[iov_count].iov_base = const_cast<uint8_t*>(records[i].payload.data);
            iovs[iov_count].iov_len = records[i].payload.size;
            ++iov_count;
        }
    }

    size_t iov_idx = 0;
    uint64_t bytes_written = 0;

    while (iov_idx < iov_count) {
        const size_t chunk = std::min(iov_count - iov_idx, max_iov_per_writev);
        const ssize_t n = ::writev(_fd, &iovs[iov_idx], static_cast<int>(chunk));
        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0) {
            // Roll back partial batch bytes so file size and `_write_offset` stay aligned.
            if (bytes_written > 0) {
                (void)ftruncate_retry_eintr(_fd, static_cast<off_t>(_write_offset));
                (void)::lseek(_fd, static_cast<off_t>(_write_offset), SEEK_SET);
            }

            return Error_Code::io_error;
        }

        bytes_written += static_cast<uint64_t>(n);
        size_t consumed = static_cast<size_t>(n);
        while (consumed > 0 && iov_idx < iov_count) {
            if (consumed >= iovs[iov_idx].iov_len) {
                consumed -= iovs[iov_idx].iov_len;
                ++iov_idx;
            } else {
                iovs[iov_idx].iov_base =
                    static_cast<uint8_t*>(iovs[iov_idx].iov_base) + consumed;
                iovs[iov_idx].iov_len -= consumed;
                consumed = 0;
            }
        }
    }

    // Only advance the internal offset after the entire batch succeeds.
    _write_offset += total_bytes;
    return Error_Code::ok;
}

Error_Code WAL_Segment::sync_data()
{
    if (_fd < 0)
        return Error_Code::not_open;

    if (fdatasync_retry_eintr(_fd) != 0)
        return Error_Code::io_error;

    return Error_Code::ok;
}

Error_Code WAL_Segment::truncate(uint64_t valid_size)
{
    if (_fd < 0)
        return Error_Code::not_open;

    if (_read_only)
        return Error_Code::invalid_arg;

    if (ftruncate_retry_eintr(_fd, static_cast<off_t>(valid_size)) != 0)
        return Error_Code::io_error;

    if (::lseek(_fd, static_cast<off_t>(valid_size), SEEK_SET) < 0)
        return Error_Code::io_error;

    _write_offset = valid_size;
    return Error_Code::ok;
}

Error_Code WAL_Segment::pread_exact(uint64_t offset, Mutable_Byte_View out) const
{
    if (_fd < 0)
        return Error_Code::not_open;

    if (out.data == nullptr && out.size > 0)
        return Error_Code::invalid_arg;

    if (out.size == 0)
        return Error_Code::ok;

    const uint64_t max_off = static_cast<uint64_t>(std::numeric_limits<off_t>::max());
    if (out.size > max_off || offset > max_off - out.size)
        return Error_Code::invalid_arg;

    size_t total = 0;
    while (total < out.size) {
        const ssize_t n = ::pread(
            _fd,
            out.data + total,
            out.size - total,
            static_cast<off_t>(offset + total));
        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0)
            return Error_Code::io_error;

        total += static_cast<size_t>(n);
    }

    return Error_Code::ok;
}

void WAL_Segment::close()
{
    if (_fd >= 0) {
        ::close(_fd);
        _fd = -1;
    }

    _segment_id = 0;
    _write_offset = 0;
    _read_only = false;
}

} // namespace: wal
