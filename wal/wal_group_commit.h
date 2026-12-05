#ifndef WAL_GROUP_COMMIT_H
#define WAL_GROUP_COMMIT_H

#include "wal_common.h"
#include "wal_core.h"
#include "wal_mpsc_batch_queue.h"

#include <atomic>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <utility>
#include <vector>

namespace wal {

class WAL_Group_Commit
{
public:
    WAL_Group_Commit() = default;
    ~WAL_Group_Commit();

    WAL_Group_Commit(const WAL_Group_Commit&) = delete;
    WAL_Group_Commit& operator=(const WAL_Group_Commit&) = delete;

    Error_Code open(const Group_Commit_Config& config);

    Error_Code append_sync(Byte_View payload, uint64_t* out_lsn);

    // Must be called after open() and before the first append_sync().
    template <typename Visitor>
    Error_Code replay(Visitor&& visitor) {
        std::lock_guard<std::mutex> lifecycle_lock(_lifecycle_mtx);
        std::unique_lock<std::shared_mutex> rw_lock(_rw_mtx);
        if (!_is_open.load(std::memory_order_acquire))
            return Error_Code::not_open;

        if (_writer_started.load(std::memory_order_acquire))
            return Error_Code::invalid_arg;

        return _core.replay(std::forward<Visitor>(visitor));
    }

    Error_Code read_at(const Record_Location& location,
                       Mutable_Byte_View out) const;

    Error_Code purge_segments_before(uint64_t min_keep_segment_id);

    uint64_t committed_lsn() const;

    void close();

private:
    Error_Code ensure_writer_started();

    void writer_loop();

private:
    WAL_Core _core;

    MPSC_Batch_Queue<Write_Request*> _queue;

    std::thread _writer_thread;

    size_t _max_batch_items = 1024;
    size_t _max_batch_bytes = 4ULL * 1024 * 1024;
    uint32_t _flush_interval_ms = 0;

    std::mutex _lifecycle_mtx;
    mutable std::shared_mutex _rw_mtx;

    std::atomic<bool> _is_open {false};
    std::atomic<bool> _writer_started {false};
};

} // namespace: wal

#endif
