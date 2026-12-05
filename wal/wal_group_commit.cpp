#include "wal_group_commit.h"

#include <chrono>
#include <limits>

namespace wal {

WAL_Group_Commit::~WAL_Group_Commit()
{
    close();
}

Error_Code WAL_Group_Commit::open(const Group_Commit_Config& config)
{
    if (config.core_options.dir.empty() || config.core_options.max_segment_bytes == 0)
        return Error_Code::invalid_arg;

    if (config.max_batch_items == 0 || config.max_batch_bytes == 0)
        return Error_Code::invalid_arg;

    if (_is_open.load(std::memory_order_acquire))
        close();

    std::lock_guard<std::mutex> lifecycle_lock(_lifecycle_mtx);
    std::unique_lock<std::shared_mutex> rw_lock(_rw_mtx);

    const Error_Code err = _core.open(config.core_options);
    if (err != Error_Code::ok)
        return err;

    _max_batch_items = config.max_batch_items;
    _max_batch_bytes = config.max_batch_bytes;
    _flush_interval_ms = config.flush_interval_ms;

    _queue.reset();
    _writer_started.store(false, std::memory_order_release);
    _is_open.store(true, std::memory_order_release);
    return Error_Code::ok;
}

Error_Code WAL_Group_Commit::ensure_writer_started()
{
    if (_writer_started.load(std::memory_order_acquire))
        return Error_Code::ok;

    std::lock_guard<std::mutex> lifecycle_lock(_lifecycle_mtx);
    if (!_is_open.load(std::memory_order_acquire))
        return Error_Code::closed;

    if (!_writer_started.load(std::memory_order_relaxed)) {
        _writer_thread = std::thread(&WAL_Group_Commit::writer_loop, this);
        _writer_started.store(true, std::memory_order_release);
    }

    return Error_Code::ok;
}

Error_Code WAL_Group_Commit::append_sync(Byte_View payload, uint64_t* out_lsn)
{
    if (!_is_open.load(std::memory_order_acquire))
        return Error_Code::closed;

    if (payload.data == nullptr && payload.size > 0)
        return Error_Code::invalid_arg;

    if (payload.size > std::numeric_limits<uint32_t>::max())
        return Error_Code::invalid_arg;

    const Error_Code start_err = ensure_writer_started();
    if (start_err != Error_Code::ok)
        return start_err;

    // Stack-allocated request node; writer notifies while holding req.mutex so
    // this stack frame stays alive until notify_one() returns.
    Write_Request req;
    req.payload = payload;

    if (!_queue.push(&req))
        return Error_Code::closed;

    req.wait();

    if (req.error == Error_Code::ok && out_lsn != nullptr)
        *out_lsn = req.assigned_lsn;

    return req.error;
}

Error_Code WAL_Group_Commit::read_at(const Record_Location& location,
                                     Mutable_Byte_View out) const
{
    std::shared_lock<std::shared_mutex> rw_lock(_rw_mtx);
    return _core.read_at(location, out);
}

Error_Code WAL_Group_Commit::purge_segments_before(uint64_t min_keep_segment_id)
{
    std::unique_lock<std::shared_mutex> rw_lock(_rw_mtx);
    return _core.purge_segments_before(min_keep_segment_id);
}

uint64_t WAL_Group_Commit::committed_lsn() const
{
    return _core.committed_lsn();
}

void WAL_Group_Commit::close()
{
    std::thread writer_to_join;
    {
        std::lock_guard<std::mutex> lifecycle_lock(_lifecycle_mtx);
        if (!_is_open.exchange(false, std::memory_order_acq_rel))
            return;

        _queue.close();
        writer_to_join = std::move(_writer_thread);
    }

    // Drain remaining queued requests and finish syncing before closing core fds.
    if (writer_to_join.joinable())
        writer_to_join.join();

    {
        std::lock_guard<std::mutex> lifecycle_lock(_lifecycle_mtx);
        std::unique_lock<std::shared_mutex> rw_lock(_rw_mtx);
        _writer_started.store(false, std::memory_order_release);
        _core.close();
    }
}

void WAL_Group_Commit::writer_loop()
{
    std::vector<Write_Request*> batch;
    batch.reserve(_max_batch_items);

    std::vector<Byte_View> payloads;
    payloads.reserve(_max_batch_items);

    while (_queue.drain(batch, _max_batch_items)) {
        size_t batch_bytes = 0;
        for (const Write_Request* req : batch)
            batch_bytes += req->payload.size;

        // Optional linger window: coalesce nearby writers into one writev + fdatasync.
        if (_flush_interval_ms > 0 &&
            batch.size() < _max_batch_items &&
            batch_bytes < _max_batch_bytes) {
            const auto deadline =
                std::chrono::steady_clock::now() +
                std::chrono::milliseconds(_flush_interval_ms);

            while (batch.size() < _max_batch_items &&
                   batch_bytes < _max_batch_bytes) {
                const size_t prev_size = batch.size();
                bool timed_out = false;
                const bool alive = _queue.drain_until(
                    batch,
                    _max_batch_items - batch.size(),
                    deadline,
                    timed_out);

                for (size_t i = prev_size; i < batch.size(); ++i)
                    batch_bytes += batch[i]->payload.size;

                if (!alive || timed_out)
                    break;
            }
        }

        payloads.clear();
        for (const Write_Request* req : batch)
            payloads.push_back(req->payload);

        uint64_t first_lsn = 0;
        Error_Code err = Error_Code::ok;
        {
            // Exclusive lock only covers append_batch (writev + rare segment rotation).
            std::unique_lock<std::shared_mutex> rw_lock(_rw_mtx);
            err = _core.append_batch(
                payloads.data(), payloads.size(), /*sync=*/false, &first_lsn);
        }

        if (err == Error_Code::ok) {
            // Shared lock prevents purge/close from mutating the segment table while
            // allowing concurrent read_at() calls to proceed unblocked during fdatasync.
            std::shared_lock<std::shared_mutex> sync_lock(_rw_mtx);
            err = _core.sync_active_segment();
        }

        if (err == Error_Code::ok) {
            for (size_t i = 0; i < batch.size(); ++i)
                batch[i]->notify(Error_Code::ok, first_lsn + i);
        } else {
            for (Write_Request* req : batch)
                req->notify(err, 0);
        }
    }
}

} // namespace: wal
