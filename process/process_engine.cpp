#include "process_engine.h"

#include <csignal>
#include <sys/prctl.h>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>

namespace asio = boost::asio;

namespace proc {

Process_Engine::Process_Engine()
    : Process_Engine(Options{})
{
}

Process_Engine::Process_Engine(Options opts)
    : opts_(opts)
{
    if (opts_.preprocess_threads == 0)
        opts_.preprocess_threads = 1;
}

Process_Engine::~Process_Engine()
{
    stop();
}

bool Process_Engine::start()
{
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mtx_);
    if (started_.load(std::memory_order_acquire))
        return true;

    // Prevent broken pipe writes from killing the host process.
    ::signal(SIGPIPE, SIG_IGN);

    // Adopt orphaned descendants so Child_Reaper reaps entire process groups cleanly
    // even inside containers where PID 1 does not reap reparented zombies.
    if (::prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0)
        spdlog::warn("PR_SET_CHILD_SUBREAPER failed: errno={}", errno);

    io_ctx_ = std::make_unique<asio::io_context>(1);
    io_work_guard_ = std::make_unique<Work_Guard>(asio::make_work_guard(*io_ctx_));
    reaper_ = std::make_unique<Child_Reaper>(*io_ctx_);
    reaper_->start();

    io_thread_ = std::thread([this]() {
        io_ctx_->run();
    });

    {
        std::unique_lock<std::shared_mutex> worker_lock(worker_mtx_);
        worker_pool_ = std::make_unique<asio::thread_pool>(opts_.preprocess_threads);
    }

    stopping_.store(false, std::memory_order_release);
    started_.store(true, std::memory_order_release);
    return true;
}

void Process_Engine::stop(std::chrono::milliseconds grace_timeout)
{
    // Serialize start()/stop() across external callers; worker/IO threads never take lifecycle_mtx_.
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mtx_);
    if (!started_.exchange(false, std::memory_order_acq_rel))
        return;

    stopping_.store(true, std::memory_order_release);

    std::unique_ptr<asio::thread_pool> pool_to_join;
    {
        std::unique_lock<std::shared_mutex> worker_lock(worker_mtx_);
        pool_to_join = std::move(worker_pool_);
    }

    // 1. Drain upstream preprocessing pool so in-flight workers finish.
    if (pool_to_join)
        pool_to_join->join();

    // 2. Barrier: wait for any concurrent external spawn() that passed the stopping_ check.
    {
        std::unique_lock<std::shared_mutex> io_fence(io_lifecycle_mtx_);
    }

    // 3. Gracefully terminate all active process groups (SIGTERM -> grace -> SIGKILL).
    terminate_all(grace_timeout);

    // 4. Wait until all child processes finish draining EOF, invoke on_exit, and unregister.
    {
        const auto zero = std::chrono::milliseconds::zero();
        const auto safety_wait =
            (grace_timeout > zero ? grace_timeout : zero) + std::chrono::seconds(5);

        std::unique_lock<std::mutex> lock(children_mtx_);
        const bool drained = children_empty_cv_.wait_for(
            lock,
            safety_wait,
            [this]() { return children_.empty(); }
        );

        if (!drained && !children_.empty()) {
            spdlog::warn("Process_Engine::stop timed out with {} active child process(es); forcing SIGKILL",
                         children_.size());

            std::vector<std::shared_ptr<Child_Process>> remaining;
            remaining.reserve(children_.size());
            for (const auto& [pid, child] : children_)
                remaining.push_back(child);
            lock.unlock();

            for (const auto& child : remaining)
                child->terminate(zero);

            lock.lock();
            children_empty_cv_.wait_for(
                lock,
                std::chrono::seconds(2),
                [this]() { return children_.empty(); }
            );
        }
    }

    // 5. Stop Child_Reaper and shut down the dedicated I/O loop.
    if (io_ctx_ && reaper_) {
        asio::post(*io_ctx_, [reaper = reaper_.get()]() {
            reaper->stop();
        });
    }

    io_work_guard_.reset();

    bool children_remaining = false;
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        children_remaining = !children_.empty();
    }

    if (children_remaining && io_ctx_)
        io_ctx_->stop();

    if (io_thread_.joinable())
        io_thread_.join();

    reaper_.reset();
    io_ctx_.reset();
    stopping_.store(false, std::memory_order_release);
}

bool Process_Engine::is_running() const noexcept
{
    return started_.load(std::memory_order_acquire) && !stopping_.load(std::memory_order_acquire);
}

std::shared_ptr<Child_Process> Process_Engine::spawn(const Process_Options& opts,
                                                     Process_Callbacks callbacks,
                                                     std::error_code& ec)
{
    ec.clear();

    std::shared_lock<std::shared_mutex> io_lock(io_lifecycle_mtx_);
    if (!started_.load(std::memory_order_acquire) || stopping_.load(std::memory_order_acquire)) {
        ec = std::make_error_code(std::errc::operation_canceled);
        return nullptr;
    }

    auto child = Child_Process::create_and_spawn(
        *io_ctx_,
        opts,
        std::move(callbacks),
        [this](pid_t pid) { unregister_child(pid); },
        ec
    );

    if (!child)
        return nullptr;

    // Queue initial stdout/stderr async reads on strand_ before exposing child.
    child->start_io();

    const pid_t pid = child->pid();
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        children_.emplace(pid, child);
    }

    reaper_->watch(
        pid,
        child->pgid(),
        [child](int raw_status, bool status_valid) {
            child->notify_reaped(raw_status, status_valid);
        },
        [child]() {
            child->notify_group_changed();
        }
    );

    return child;
}

size_t Process_Engine::active_count() const
{
    std::lock_guard<std::mutex> lock(children_mtx_);
    return children_.size();
}

void Process_Engine::terminate_all(std::chrono::milliseconds grace_timeout)
{
    std::vector<std::shared_ptr<Child_Process>> snapshot;
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        snapshot.reserve(children_.size());
        for (const auto& [pid, child] : children_)
            snapshot.push_back(child);
    }

    for (const auto& child : snapshot)
        child->terminate(grace_timeout);
}

void Process_Engine::unregister_child(pid_t pid)
{
    std::lock_guard<std::mutex> lock(children_mtx_);
    children_.erase(pid);
    if (children_.empty())
        children_empty_cv_.notify_all();
}

} // namespace: proc
