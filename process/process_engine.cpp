#include "process_engine.h"

#include "child_process_impl.h"
#include "child_reaper.h"

#include <cerrno>
#include <csignal>
#include <sys/prctl.h>
#include <utility>
#include <vector>

#include <boost/asio/post.hpp>
#include <spdlog/spdlog.h>

namespace asio = boost::asio;

namespace proc {

Process_Engine::Process_Engine() = default;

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

    io_ctx_ = std::make_shared<asio::io_context>(1);
    io_work_guard_ = std::make_unique<Work_Guard>(asio::make_work_guard(*io_ctx_));
    reaper_ = std::make_unique<Child_Reaper>(*io_ctx_);
    if (!reaper_->start()) {
        reaper_.reset();
        io_work_guard_.reset();
        io_ctx_.reset();
        return false;
    }

    io_thread_ = std::thread([this]() {
        io_ctx_->run();
    });

    started_.store(true, std::memory_order_release);
    return true;
}

void Process_Engine::stop(std::chrono::milliseconds grace)
{
    // Serialize start()/stop() across external callers; I/O callbacks never take lifecycle_mtx_.
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mtx_);
    if (!started_.exchange(false, std::memory_order_acq_rel))
        return;

    // 1. Barrier: wait for any concurrent external spawn() that passed the started_ check.
    {
        std::unique_lock<std::shared_mutex> io_fence(io_lifecycle_mtx_);
    }

    // 2. Gracefully terminate all active process groups (SIGTERM -> grace -> SIGKILL).
    terminate_all(grace);

    // 3. Wait until all child processes finish draining EOF, invoke on_exit, and unregister.
    {
        const auto zero = std::chrono::milliseconds::zero();
        const auto safety_wait =
            (grace > zero ? grace : zero) + std::chrono::seconds(5);

        std::unique_lock<std::mutex> lock(children_mtx_);
        const bool drained = children_empty_cv_.wait_for(
            lock,
            safety_wait,
            [this]() { return children_.empty(); }
        );

        if (!drained) {
            spdlog::warn("Process_Engine::stop timed out with {} active child process(es)",
                         children_.size());
        }
    }

    // 4. Stop Child_Reaper and shut down the dedicated I/O loop.
    asio::post(*io_ctx_, [reaper = reaper_.get()]() {
        reaper->stop();
    });

    io_work_guard_.reset();

    bool children_remaining = false;
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        children_remaining = !children_.empty();
    }

    if (children_remaining)
        io_ctx_->stop();

    if (io_thread_.joinable())
        io_thread_.join();

    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        children_.clear();
    }

    reaper_.reset();
    io_ctx_.reset();
}

bool Process_Engine::running() const noexcept
{
    return started_.load(std::memory_order_acquire);
}

std::shared_ptr<Child_Process> Process_Engine::spawn(const Process_Options& opts,
                                                     Process_Callbacks callbacks,
                                                     std::error_code& ec)
{
    ec.clear();

    std::shared_lock<std::shared_mutex> io_lock(io_lifecycle_mtx_);
    if (!started_.load(std::memory_order_acquire)) {
        ec = std::make_error_code(std::errc::operation_canceled);
        return nullptr;
    }

    auto child = Child_Process_Impl::spawn(
        io_ctx_,
        opts,
        std::move(callbacks),
        [this](pid_t pid) { remove(pid); },
        ec
    );

    if (!child)
        return nullptr;

    // Register before starting I/O or reaping so callbacks always see the active child
    // and weak_ptr closures cannot expire while the child is still live.
    const pid_t pid = child->pid();
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        children_.emplace(pid, child);
    }

    child->start_io();

    std::weak_ptr<Child_Process_Impl> weak_child = child;
    reaper_->watch(
        pid,
        child->pgid(),
        [weak_child](int wstatus) {
            if (auto locked = weak_child.lock())
                locked->notify_reaped(wstatus);
        }
    );

    return child;
}

size_t Process_Engine::active_count() const
{
    std::lock_guard<std::mutex> lock(children_mtx_);
    return children_.size();
}

void Process_Engine::terminate_all(std::chrono::milliseconds grace)
{
    std::vector<std::shared_ptr<Child_Process>> snapshot;
    {
        std::lock_guard<std::mutex> lock(children_mtx_);
        snapshot.reserve(children_.size());
        for (const auto& [pid, child] : children_)
            snapshot.push_back(child);
    }

    for (const auto& child : snapshot)
        child->terminate(grace);
}

void Process_Engine::remove(pid_t pid)
{
    std::lock_guard<std::mutex> lock(children_mtx_);
    children_.erase(pid);
    if (children_.empty())
        children_empty_cv_.notify_all();
}

} // namespace: proc
