#ifndef WAL_COMMON_H
#define WAL_COMMON_H

#include <cerrno>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>

namespace wal {

inline constexpr uint16_t record_magic = 0x574C; // "WL"
inline constexpr uint32_t meta_file_magic = 0x314D4C57; // "WLM1" in little-endian
inline constexpr uint16_t meta_file_version = 1;
inline constexpr size_t meta_header_wire_size = 16;

enum class Error_Code : uint8_t {
    ok = 0,
    io_error,
    corrupted,
    closed,
    invalid_arg,
    not_open,
    fingerprint_mismatch,
};

enum class Scan_Status : uint8_t {
    ok = 0,
    eof,
    truncated_tail, // Safe to truncate at last valid offset
    corrupted_data, // Fatal mid-file corruption
    io_error,
};

struct Byte_View {
    const uint8_t* data = nullptr;
    size_t size = 0;
};

struct Mutable_Byte_View {
    uint8_t* data = nullptr;
    size_t size = 0;
};

inline constexpr size_t record_header_wire_size = 20;

struct Record_Header
{
    uint32_t crc32c = 0;
    uint32_t length = 0;
    uint16_t flags = 0;
    uint16_t magic = 0;
    uint64_t lsn = 0;
};

static_assert(
    sizeof(Record_Header::crc32c) +
    sizeof(Record_Header::length) +
    sizeof(Record_Header::flags) +
    sizeof(Record_Header::magic) +
    sizeof(Record_Header::lsn) == record_header_wire_size,
    "Unexpected 'Record_Header' wire size"
);

struct Record_Location {
    uint64_t segment_id = 0;
    uint64_t offset = 0; // Byte offset of the record header within the segment.
    uint32_t length = 0; // Payload byte length.
};

struct Record_View {
    uint64_t lsn = 0;
    uint16_t flags = 0;
    Byte_View payload;
    Record_Location location;
};

struct WAL_Options
{
    std::string dir;
    uint64_t max_segment_bytes = 64ULL * 1024 * 1024;
    bool sync_on_rotate = true;
    std::string snapshot_fingerprint;
};

struct Group_Commit_Config
{
    WAL_Options core_options;
    size_t max_batch_items = 1024;
    size_t max_batch_bytes = 4ULL * 1024 * 1024;
    uint32_t flush_interval_ms = 0; // Linger window for group commit; 0 = flush immediately.
};

// Stack-allocated request node for synchronous group commit (zero heap alloc).
struct Write_Request
{
    Byte_View payload;
    uint64_t assigned_lsn = 0;
    Error_Code error = Error_Code::closed;
    std::mutex mutex;
    std::condition_variable cv;
    bool done = false;

    void notify(Error_Code err, uint64_t lsn) noexcept {
        std::lock_guard<std::mutex> lock(mutex);
        error = err;
        assigned_lsn = lsn;
        done = true;
        // Must notify while holding the lock so the caller cannot wake up
        // and destroy this stack-allocated object before notify_one returns.
        cv.notify_one();
    }

    void wait() noexcept {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock, [this]() noexcept { return done; });
    }
};

} // namespace: wal

#endif
