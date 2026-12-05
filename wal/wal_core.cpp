#include "wal_core.h"

#include "wal_record_codec.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <limits>
#include <sys/stat.h>
#include <unistd.h>

namespace wal {

static constexpr const char* meta_file_name = "wal.meta";
static constexpr const char* meta_tmp_file_name = "wal.meta.tmp";
static constexpr size_t max_meta_fingerprint_bytes = 16ULL * 1024 * 1024;
static constexpr size_t stack_record_view_limit = 64;

static std::string join_path(const std::string& dir, const char* filename)
{
    if (dir.empty())
        return std::string(filename);

    if (dir.back() == '/')
        return dir + filename;

    return dir + "/" + filename;
}

static std::string format_segment_filename(uint64_t segment_id)
{
    char buf[32];
    const int n = std::snprintf(
        buf, sizeof(buf), "%06llu.wal", static_cast<unsigned long long>(segment_id));
    return std::string(buf, static_cast<size_t>(n));
}

static bool parse_segment_filename(const char* name, uint64_t& out_id) noexcept
{
    if (name == nullptr)
        return false;

    const size_t len = std::strlen(name);
    constexpr size_t ext_len = 4; // ".wal"
    constexpr size_t min_digits = 6; // Canonical format: %06llu.wal
    if (len < min_digits + ext_len)
        return false;

    if (std::memcmp(name + len - ext_len, ".wal", ext_len) != 0)
        return false;

    const size_t digits_len = len - ext_len;
    if (digits_len > min_digits && name[0] == '0')
        return false;

    uint64_t val = 0;
    for (size_t i = 0; i < digits_len; ++i) {
        const char ch = name[i];
        if (ch < '0' || ch > '9')
            return false;

        const uint64_t digit = static_cast<uint64_t>(ch - '0');
        if (val > (std::numeric_limits<uint64_t>::max() - digit) / 10)
            return false;

        val = val * 10 + digit;
    }

    if (val == 0)
        return false;

    out_id = val;
    return true;
}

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

static int open_retry_eintr(const char* path, int flags, mode_t mode) noexcept
{
    int fd = -1;
    do {
        fd = ::open(path, flags, mode);
    } while (fd < 0 && errno == EINTR);

    return fd;
}

static bool write_all(int fd, const uint8_t* data, size_t size) noexcept
{
    size_t written = 0;
    while (written < size) {
        const ssize_t n = ::write(fd, data + written, size - written);
        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0)
            return false;

        written += static_cast<size_t>(n);
    }

    return true;
}

static bool read_all(int fd, uint8_t* data, size_t size) noexcept
{
    size_t total = 0;
    while (total < size) {
        const ssize_t n = ::read(fd, data + total, size - total);
        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0)
            return false;

        total += static_cast<size_t>(n);
    }

    return true;
}

static bool fdatasync_retry_eintr(int fd) noexcept
{
    int rc = -1;
    do {
        rc = ::fdatasync(fd);
    } while (rc != 0 && errno == EINTR);

    return rc == 0;
}

static bool fsync_retry_eintr(int fd) noexcept
{
    int rc = -1;
    do {
        rc = ::fsync(fd);
    } while (rc != 0 && errno == EINTR);

    return rc == 0;
}

WAL_Core::~WAL_Core()
{
    close();
}

Error_Code WAL_Core::open(const WAL_Options& options)
{
    if (options.dir.empty() || options.max_segment_bytes == 0)
        return Error_Code::invalid_arg;

    if (options.snapshot_fingerprint.size() > max_meta_fingerprint_bytes)
        return Error_Code::invalid_arg;

    if (_is_open)
        close();

    struct stat dir_st {};
    if (::stat(options.dir.c_str(), &dir_st) != 0) {
        if (errno != ENOENT)
            return Error_Code::io_error;

        if (::mkdir(options.dir.c_str(), 0755) != 0)
            return Error_Code::io_error;
    } else if (!S_ISDIR(dir_st.st_mode)) {
        return Error_Code::io_error;
    }

    DIR* dirp = ::opendir(options.dir.c_str());
    if (dirp == nullptr)
        return Error_Code::io_error;

    std::vector<uint64_t> segment_ids;
    while (true) {
        errno = 0;
        struct dirent* entry = ::readdir(dirp);
        if (entry == nullptr) {
            const int saved_errno = errno;
            ::closedir(dirp);
            if (saved_errno != 0)
                return Error_Code::io_error;

            break;
        }

        uint64_t seg_id = 0;
        if (parse_segment_filename(entry->d_name, seg_id))
            segment_ids.push_back(seg_id);
    }

    std::sort(segment_ids.begin(), segment_ids.end());

    _options = options;

    Error_Code meta_err = check_or_write_meta(!segment_ids.empty());
    if (meta_err != Error_Code::ok) {
        _options = WAL_Options {};
        return meta_err;
    }

    if (segment_ids.empty()) {
        WAL_Segment first_seg;
        const std::string seg_path = join_path(_options.dir, format_segment_filename(1).c_str());
        Error_Code err = first_seg.open(seg_path, 1, /*read_only=*/false);
        if (err != Error_Code::ok) {
            _options = WAL_Options {};
            return err;
        }

        err = sync_parent_dir();
        if (err != Error_Code::ok) {
            first_seg.close();
            _options = WAL_Options {};
            return err;
        }

        _segments.push_back(std::move(first_seg));
    } else {
        _segments.reserve(segment_ids.size());
        for (size_t i = 0; i < segment_ids.size(); ++i) {
            const bool is_last = (i + 1 == segment_ids.size());
            const uint64_t seg_id = segment_ids[i];
            const std::string seg_path =
                join_path(_options.dir, format_segment_filename(seg_id).c_str());

            WAL_Segment seg;
            const Error_Code err = seg.open(seg_path, seg_id, /*read_only=*/!is_last);
            if (err != Error_Code::ok) {
                close();
                return err;
            }

            _segments.push_back(std::move(seg));
        }
    }

    _next_lsn = 1;
    _committed_lsn.store(0, std::memory_order_release);
    _is_open = true;
    return Error_Code::ok;
}

bool WAL_Core::is_open() const
{
    return _is_open;
}

Error_Code WAL_Core::append_batch(const Byte_View* payloads,
                                  size_t cnt,
                                  bool sync,
                                  uint64_t* out_first_lsn)
{
    if (!_is_open || _segments.empty())
        return Error_Code::not_open;

    if (payloads == nullptr && cnt > 0)
        return Error_Code::invalid_arg;

    if (cnt == 0) {
        if (out_first_lsn != nullptr)
            *out_first_lsn = _next_lsn;

        return Error_Code::ok;
    }

    for (size_t i = 0; i < cnt; ++i) {
        if (payloads[i].data == nullptr && payloads[i].size > 0)
            return Error_Code::invalid_arg;

        if (payloads[i].size > std::numeric_limits<uint32_t>::max())
            return Error_Code::invalid_arg;
    }

    const uint64_t first_lsn = _next_lsn;

    Record_View stack_views[stack_record_view_limit];
    std::vector<Record_View> heap_views;

    size_t idx = 0;
    while (idx < cnt) {
        const uint64_t cur_offset = _segments.back().write_offset();
        const uint64_t first_rec_bytes = record_header_wire_size + payloads[idx].size;
        if (cur_offset > 0 &&
            (cur_offset >= _options.max_segment_bytes ||
             first_rec_bytes > _options.max_segment_bytes - cur_offset)) {
            const Error_Code rot_err = rotate_segment();
            if (rot_err != Error_Code::ok)
                return rot_err;
        }

        // Pack as many consecutive records as fit into the current active segment.
        // Always include at least one record when the segment is empty so oversized
        // single records still make progress.
        uint64_t projected = _segments.back().write_offset();
        size_t end = idx;
        do {
            projected += record_header_wire_size + payloads[end].size;
            ++end;
        } while (end < cnt &&
                 projected <= _options.max_segment_bytes &&
                 record_header_wire_size + payloads[end].size <= _options.max_segment_bytes - projected);

        const size_t chunk_len = end - idx;
        Record_View* views = stack_views;
        if (chunk_len > stack_record_view_limit) {
            heap_views.resize(chunk_len);
            views = heap_views.data();
        }

        for (size_t k = 0; k < chunk_len; ++k) {
            views[k].lsn = _next_lsn + k;
            views[k].flags = 0;
            views[k].payload = payloads[idx + k];
            views[k].location = Record_Location {};
        }

        const Error_Code write_err = _segments.back().append_batch(views, chunk_len);
        if (write_err != Error_Code::ok)
            return write_err;

        _next_lsn += chunk_len;
        idx = end;
    }

    if (sync) {
        const Error_Code sync_err = sync_active_segment();
        if (sync_err != Error_Code::ok)
            return sync_err;
    }

    if (out_first_lsn != nullptr)
        *out_first_lsn = first_lsn;

    return Error_Code::ok;
}

Error_Code WAL_Core::sync_active_segment()
{
    if (!_is_open || _segments.empty())
        return Error_Code::not_open;

    const Error_Code err = _segments.back().sync_data();
    if (err != Error_Code::ok)
        return err;

    if (_next_lsn > 1)
        _committed_lsn.store(_next_lsn - 1, std::memory_order_release);

    return Error_Code::ok;
}

Error_Code WAL_Core::read_at(const Record_Location& location,
                             Mutable_Byte_View out) const
{
    if (!_is_open)
        return Error_Code::not_open;

    const auto it = std::lower_bound(
        _segments.begin(),
        _segments.end(),
        location.segment_id,
        [](const WAL_Segment& seg, uint64_t id) noexcept {
            return seg.id() < id;
        });

    if (it == _segments.end() || it->id() != location.segment_id)
        return Error_Code::invalid_arg;

    if (out.data == nullptr && location.length > 0)
        return Error_Code::invalid_arg;

    if (out.size < location.length)
        return Error_Code::invalid_arg;

    const uint64_t max_off = static_cast<uint64_t>(std::numeric_limits<off_t>::max());
    const uint64_t total_frame_bytes =
        static_cast<uint64_t>(record_header_wire_size) + location.length;
    if (location.offset > max_off - total_frame_bytes)
        return Error_Code::invalid_arg;

    uint8_t hdr_buf[record_header_wire_size];
    Error_Code err = it->pread_exact(
        location.offset, Mutable_Byte_View{hdr_buf, record_header_wire_size});
    if (err != Error_Code::ok)
        return err;

    Record_Header header {};
    Record_Codec::decode_header(hdr_buf, header);

    if (header.magic != record_magic || header.length != location.length)
        return Error_Code::corrupted;

    if (location.length > 0) {
        err = it->pread_exact(
            location.offset + record_header_wire_size,
            Mutable_Byte_View{out.data, location.length});
        if (err != Error_Code::ok)
            return err;
    }

    const Byte_View payload_view{
        location.length > 0 ? out.data : nullptr,
        location.length
    };
    if (!Record_Codec::verify_checksum(header, payload_view))
        return Error_Code::corrupted;

    return Error_Code::ok;
}

Error_Code WAL_Core::purge_segments_before(uint64_t min_keep_segment_id)
{
    if (!_is_open)
        return Error_Code::not_open;

    // Never purge the current active segment.
    if (_segments.size() <= 1)
        return Error_Code::ok;

    size_t remove_count = 0;
    const size_t max_removable = _segments.size() - 1;
    while (remove_count < max_removable &&
           _segments[remove_count].id() < min_keep_segment_id) {
        const uint64_t seg_id = _segments[remove_count].id();
        const std::string seg_path =
            join_path(_options.dir, format_segment_filename(seg_id).c_str());

        // Unlink before closing so a failed unlink never leaves a closed segment live.
        if (::unlink(seg_path.c_str()) != 0 && errno != ENOENT) {
            if (remove_count > 0) {
                _segments.erase(
                    _segments.begin(),
                    _segments.begin() + static_cast<std::ptrdiff_t>(remove_count));
                (void)sync_parent_dir();
            }

            return Error_Code::io_error;
        }

        _segments[remove_count].close();
        ++remove_count;
    }

    if (remove_count == 0)
        return Error_Code::ok;

    _segments.erase(
        _segments.begin(),
        _segments.begin() + static_cast<std::ptrdiff_t>(remove_count));

    return sync_parent_dir();
}

uint64_t WAL_Core::committed_lsn() const
{
    return _committed_lsn.load(std::memory_order_acquire);
}

void WAL_Core::close()
{
    for (WAL_Segment& seg : _segments)
        seg.close();
    _segments.clear();
    _options = WAL_Options {};
    _next_lsn = 1;
    _committed_lsn.store(0, std::memory_order_release);
    _is_open = false;
}

Error_Code WAL_Core::rotate_segment()
{
    if (_segments.empty())
        return Error_Code::not_open;

    if (_options.sync_on_rotate) {
        const Error_Code sync_err = _segments.back().sync_data();
        if (sync_err != Error_Code::ok)
            return sync_err;

        if (_next_lsn > 1)
            _committed_lsn.store(_next_lsn - 1, std::memory_order_release);
    }

    const uint64_t next_id = _segments.back().id() + 1;
    const std::string next_path =
        join_path(_options.dir, format_segment_filename(next_id).c_str());

    WAL_Segment next_seg;
    Error_Code err = next_seg.open(next_path, next_id, /*read_only=*/false);
    if (err != Error_Code::ok)
        return err;

    err = sync_parent_dir();
    if (err != Error_Code::ok) {
        next_seg.close();
        return err;
    }

    _segments.push_back(std::move(next_seg));
    return Error_Code::ok;
}

Error_Code WAL_Core::truncate_active_tail(WAL_Segment& seg, uint64_t valid_size)
{
    Error_Code err = seg.truncate(valid_size);
    if (err != Error_Code::ok)
        return err;

    return seg.sync_data();
}

Error_Code WAL_Core::sync_parent_dir() const
{
    const int dir_fd = open_retry_eintr(
        _options.dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC, 0);
    if (dir_fd < 0)
        return Error_Code::io_error;

    const bool synced = fsync_retry_eintr(dir_fd);
    ::close(dir_fd);
    return synced ? Error_Code::ok : Error_Code::io_error;
}

Error_Code WAL_Core::check_or_write_meta(bool has_existing_segments) const
{
    if (_options.snapshot_fingerprint.empty())
        return Error_Code::ok;

    const std::string meta_path = join_path(_options.dir, meta_file_name);
    struct stat st {};
    if (::stat(meta_path.c_str(), &st) == 0)
        return verify_meta_file(_options.snapshot_fingerprint);

    if (errno != ENOENT)
        return Error_Code::io_error;

    // Existing segments without a matching wal.meta cannot satisfy a fingerprint check.
    if (has_existing_segments)
        return Error_Code::fingerprint_mismatch;

    return write_meta_atomic(_options.snapshot_fingerprint);
}

Error_Code WAL_Core::write_meta_atomic(const std::string& fingerprint) const
{
    const size_t total_size = meta_header_wire_size + fingerprint.size();
    std::vector<uint8_t> buf(total_size);

    put_le32(buf.data() + 4, meta_file_magic);
    put_le16(buf.data() + 8, meta_file_version);
    put_le16(buf.data() + 10, 0);
    put_le32(buf.data() + 12, static_cast<uint32_t>(fingerprint.size()));
    if (!fingerprint.empty())
        std::memcpy(buf.data() + meta_header_wire_size, fingerprint.data(), fingerprint.size());

    const uint32_t crc = Record_Codec::crc32c_extend(
        0, buf.data() + sizeof(uint32_t), total_size - sizeof(uint32_t));
    put_le32(buf.data(), crc);

    const std::string tmp_path = join_path(_options.dir, meta_tmp_file_name);
    const std::string meta_path = join_path(_options.dir, meta_file_name);

    const int fd = open_retry_eintr(
        tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return Error_Code::io_error;

    const bool ok = write_all(fd, buf.data(), buf.size()) && fdatasync_retry_eintr(fd);
    ::close(fd);

    if (!ok) {
        (void)::unlink(tmp_path.c_str());
        return Error_Code::io_error;
    }

    if (::rename(tmp_path.c_str(), meta_path.c_str()) != 0) {
        (void)::unlink(tmp_path.c_str());
        return Error_Code::io_error;
    }

    return sync_parent_dir();
}

Error_Code WAL_Core::verify_meta_file(const std::string& expected_fingerprint) const
{
    const std::string meta_path = join_path(_options.dir, meta_file_name);
    const int fd = open_retry_eintr(meta_path.c_str(), O_RDONLY | O_CLOEXEC, 0);
    if (fd < 0)
        return Error_Code::io_error;

    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
        ::close(fd);
        return Error_Code::io_error;
    }

    const uint64_t file_size = static_cast<uint64_t>(st.st_size);
    if (file_size < meta_header_wire_size ||
        file_size > meta_header_wire_size + max_meta_fingerprint_bytes) {
        ::close(fd);
        return Error_Code::corrupted;
    }

    std::vector<uint8_t> buf(static_cast<size_t>(file_size));
    const bool read_ok = read_all(fd, buf.data(), buf.size());
    ::close(fd);
    if (!read_ok)
        return Error_Code::io_error;

    const uint32_t stored_crc = get_le32(buf.data() + 0);
    const uint32_t magic = get_le32(buf.data() + 4);
    const uint16_t version = get_le16(buf.data() + 8);
    const uint16_t reserved = get_le16(buf.data() + 10);
    const uint32_t fp_len = get_le32(buf.data() + 12);

    if (magic != meta_file_magic ||
        version != meta_file_version ||
        reserved != 0 ||
        meta_header_wire_size + fp_len != file_size) {
        return Error_Code::corrupted;
    }

    const uint32_t actual_crc = Record_Codec::crc32c_extend(
        0, buf.data() + sizeof(uint32_t), buf.size() - sizeof(uint32_t));
    if (actual_crc != stored_crc)
        return Error_Code::corrupted;

    if (fp_len != expected_fingerprint.size())
        return Error_Code::fingerprint_mismatch;

    if (fp_len > 0 &&
        std::memcmp(buf.data() + meta_header_wire_size, expected_fingerprint.data(), fp_len) != 0) {
        return Error_Code::fingerprint_mismatch;
    }

    return Error_Code::ok;
}

} // namespace: wal
