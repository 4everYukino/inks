#include "child_reaper.h"

#include <cerrno>
#include <csignal>
#include <sys/wait.h>
#include <utility>
#include <vector>

#include <boost/asio/post.hpp>
#include <spdlog/spdlog.h>

namespace asio = boost::asio;

namespace proc {

Child_Reaper::Child_Reaper(asio::io_context& ioc)
    : ioc_(ioc),
      signals_(ioc)
{
}

Child_Reaper::~Child_Reaper()
{
    stop();
}

void Child_Reaper::start()
{
    std::lock_guard<std::mutex> lock(mtx_);
    if (running_)
        return;

    boost::system::error_code ec;
    signals_.add(SIGCHLD, ec);
    if (ec) {
        spdlog::error("Child_Reaper failed to register SIGCHLD: {}", ec.message());
        return;
    }

    running_ = true;
    arm_signal_wait();
}

void Child_Reaper::stop()
{
    std::lock_guard<std::mutex> lock(mtx_);
    if (!running_)
        return;

    running_ = false;

    boost::system::error_code ec;
    signals_.cancel(ec);
    signals_.clear(ec);
    watchers_.clear();
}

void Child_Reaper::watch(pid_t leader_pid,
                         pid_t pgid,
                         Reap_Callback on_leader_reaped,
                         Group_Callback on_group_changed)
{
    if (leader_pid <= 0 || pgid <= 0)
        return;

    Pending_Dispatch immediate;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!running_)
            return;

        Watcher_Entry entry;
        entry.leader_pid = leader_pid;
        entry.pgid = pgid;
        entry.on_leader_reaped = std::move(on_leader_reaped);
        entry.on_group_changed = std::move(on_group_changed);

        const bool done = reap_entry_locked(entry, immediate);
        if (!done)
            watchers_[leader_pid] = std::move(entry);
    }

    if (immediate.leader_cb || immediate.group_cb) {
        asio::post(ioc_, [dispatch = std::move(immediate)]() {
            if (dispatch.leader_cb)
                dispatch.leader_cb(dispatch.raw_status, dispatch.status_valid);

            if (dispatch.group_cb)
                dispatch.group_cb();
        });
    }
}

void Child_Reaper::arm_signal_wait()
{
    signals_.async_wait(
        [this](const boost::system::error_code& ec, int signo) {
            on_sigchld(ec, signo);
        }
    );
}

void Child_Reaper::on_sigchld(const boost::system::error_code& ec, int /*signo*/)
{
    if (ec == asio::error::operation_aborted)
        return;

    if (ec)
        spdlog::warn("Child_Reaper SIGCHLD wait error: {}", ec.message());

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!running_)
            return;

        arm_signal_wait();
    }

    reap_all();
}

void Child_Reaper::reap_all()
{
    std::vector<Pending_Dispatch> dispatches;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        for (auto it = watchers_.begin(); it != watchers_.end(); ) {
            Pending_Dispatch item;
            const bool done = reap_entry_locked(it->second, item);
            if (item.leader_cb || item.group_cb)
                dispatches.push_back(std::move(item));

            if (done)
                it = watchers_.erase(it);
            else
                ++it;
        }
    }

    for (auto& item : dispatches) {
        if (item.leader_cb)
            item.leader_cb(item.raw_status, item.status_valid);

        if (item.group_cb)
            item.group_cb();
    }
}

bool Child_Reaper::reap_entry_locked(Watcher_Entry& entry, Pending_Dispatch& out)
{
    bool reaped_descendant = false;

    while (true) {
        int status = 0;
        pid_t ret = -1;
        do {
            ret = ::waitpid(-entry.pgid, &status, WNOHANG);
        } while (ret < 0 && errno == EINTR);

        if (ret > 0) {
            if (ret == entry.leader_pid && !entry.leader_reaped) {
                entry.leader_reaped = true;
                out.leader_cb = std::move(entry.on_leader_reaped);
                out.raw_status = status;
                out.status_valid = true;
            } else {
                reaped_descendant = true;
            }

            continue;
        }

        if (ret == 0) {
            if (reaped_descendant && entry.on_group_changed)
                out.group_cb = entry.on_group_changed;

            return false;
        }

        if (errno == ECHILD) {
            if (!entry.leader_reaped && entry.on_leader_reaped) {
                entry.leader_reaped = true;
                out.leader_cb = std::move(entry.on_leader_reaped);
                out.raw_status = 0;
                out.status_valid = false;
            }

            if (entry.on_group_changed)
                out.group_cb = std::move(entry.on_group_changed);

            return true;
        }

        spdlog::warn("Child_Reaper waitpid(-{}) failed: errno={}", entry.pgid, errno);
        return false;
    }
}

} // namespace: proc
