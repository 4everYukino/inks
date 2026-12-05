#ifndef WAL_MPSC_BATCH_QUEUE_H
#define WAL_MPSC_BATCH_QUEUE_H

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <iterator>
#include <mutex>
#include <utility>
#include <vector>

namespace wal {

template <typename T>
class MPSC_Batch_Queue
{
public:
    MPSC_Batch_Queue() = default;
    ~MPSC_Batch_Queue() = default;

    MPSC_Batch_Queue(const MPSC_Batch_Queue&) = delete;
    MPSC_Batch_Queue& operator=(const MPSC_Batch_Queue&) = delete;

    // Returns false if the queue has been closed.
    bool push(T item) {
        bool empty = false;

        {
            std::lock_guard<std::mutex> lock(_mtx);
            if (_closed)
                return false;

            empty = _pending.empty();
            _pending.push_back(std::move(item));
        }

        if (empty)
            _cv.notify_one();

        return true;
    }

    // Blocks until data is available or closed.
    // Returns false when closed and empty, or if cnt == 0.
    bool drain(std::vector<T>& out, size_t cnt) {
        out.clear();
        if (cnt == 0)
            return false;

        std::unique_lock<std::mutex> lock(_mtx);

        _cv.wait(lock,
                 [this]() {
                    return _closed || !_pending.empty();
                 });

        if (_pending.empty())
            return false;

        take_pending_locked(out, cnt);
        return true;
    }

    // Waits until data is available, the queue is closed, or `deadline` expires.
    // Appends up to `max_cnt` items into `out`.
    // Returns false only when closed and empty.
    template <typename Clock, typename Duration>
    bool drain_until(std::vector<T>& out,
                     size_t max_cnt,
                     const std::chrono::time_point<Clock, Duration>& deadline,
                     bool& out_timed_out) {
        out_timed_out = false;
        if (max_cnt == 0)
            return true;

        std::unique_lock<std::mutex> lock(_mtx);

        const bool ready = _cv.wait_until(
            lock,
            deadline,
            [this]() {
                return _closed || !_pending.empty();
            });

        if (!ready) {
            out_timed_out = true;
            return !_closed;
        }

        if (_pending.empty())
            return false;

        take_pending_locked(out, max_cnt);
        return true;
    }

    void reset() {
        std::lock_guard<std::mutex> lock(_mtx);
        _pending.clear();
        _closed = false;
    }

    void close() {
        {
            std::lock_guard<std::mutex> lock(_mtx);
            _closed = true;
        }

        _cv.notify_all();
    }

private:
    void take_pending_locked(std::vector<T>& out, size_t max_cnt) {
        if (out.empty() && _pending.size() <= max_cnt) {
            out.swap(_pending);
            return;
        }

        if (_pending.size() <= max_cnt) {
            out.insert(out.end(),
                       std::make_move_iterator(_pending.begin()),
                       std::make_move_iterator(_pending.end()));
            _pending.clear();
            return;
        }

        const auto take = static_cast<typename std::vector<T>::difference_type>(max_cnt);
        out.insert(out.end(),
                   std::make_move_iterator(_pending.begin()),
                   std::make_move_iterator(_pending.begin() + take));
        _pending.erase(_pending.begin(), _pending.begin() + take);
    }
    std::mutex _mtx;

    std::condition_variable _cv;

    std::vector<T> _pending;

    bool _closed = false;
};

} // namespace: wal

#endif
