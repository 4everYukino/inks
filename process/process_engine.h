#ifndef PROCESS_ENGINE_H
#define PROCESS_ENGINE_H

#include "child_process.h"
#include "child_reaper.h"
#include "process_options.h"

#include <sys/types.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>

namespace proc {

class Process_Engine
{
public:
    struct Options
    {
        size_t preprocess_threads = 4;
    };

    Process_Engine();
    explicit Process_Engine(Options opts);
    ~Process_Engine();

    Process_Engine(const Process_Engine&) = delete;
    Process_Engine& operator=(const Process_Engine&) = delete;

    bool start();

    // Must be called from an external thread (not from worker_pool_ or I/O callbacks).
    void stop(std::chrono::milliseconds grace_timeout = std::chrono::milliseconds(3000));

    bool is_running() const noexcept;

    // Submits CPU-bound preprocessing work onto the isolated upstream thread pool.
    template <typename Fn>
    bool post_preprocess(Fn&& fn)
    {
        std::shared_lock<std::shared_mutex> lock(worker_mtx_);
        if (!started_.load(std::memory_order_acquire) ||
                stopping_.load(std::memory_order_acquire) ||
                !worker_pool_) {
            return false;
        }

        boost::asio::post(*worker_pool_, std::forward<Fn>(fn));

        return true;
    }

    // Spawns a child in its own process group and binds bidirectional async pipes.
    std::shared_ptr<Child_Process> spawn(const Process_Options& opts,
                                         Process_Callbacks callbacks,
                                         std::error_code& ec);

    size_t active_count() const;

    void terminate_all(std::chrono::milliseconds grace_timeout = std::chrono::milliseconds(3000));

private:
    void unregister_child(pid_t pid);

private:
    using Work_Guard = boost::asio::executor_work_guard<boost::asio::io_context::executor_type>;

    Options opts_;

    std::unique_ptr<boost::asio::io_context> io_ctx_;
    std::unique_ptr<Work_Guard> io_work_guard_;
    std::unique_ptr<Child_Reaper> reaper_;
    std::thread io_thread_;

    mutable std::shared_mutex worker_mtx_;
    std::unique_ptr<boost::asio::thread_pool> worker_pool_;

    mutable std::shared_mutex io_lifecycle_mtx_;

    mutable std::mutex children_mtx_;
    std::unordered_map<pid_t, std::shared_ptr<Child_Process>> children_;
    std::condition_variable children_empty_cv_;

    std::mutex lifecycle_mtx_;
    std::atomic<bool> started_ {false};
    std::atomic<bool> stopping_ {false};
};

} // namespace: proc

#endif
