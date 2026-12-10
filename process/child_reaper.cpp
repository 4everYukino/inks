#include "child_reaper.h"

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

bool Child_Reaper::start()
{
    std::lock_guard<std::mutex> lock(mtx_);
    if (running_)
        return true;

    boost::system::error_code ec;
    signals_.add(SIGCHLD, ec);
    if (ec) {
        spdlog::error("Child_Reaper failed to register SIGCHLD: {}", ec.message());
        return false;
    }

    running_ = true;
    wait_signal();
    return true;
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

void Child_Reaper::watch(pid_t pid,
                         pid_t pgid,
                         Reap_Fn on_reaped)
{
    if (pid <= 0 || pgid <= 0)
        return;

    Dispatch immediate;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!running_)
            return;

        Entry entry;
        entry.pid = pid;
        entry.pgid = pgid;
        entry.on_reaped = std::move(on_reaped);

        const bool done = reap_entry_locked(entry, immediate);
        if (!done)
            watchers_[pid] = std::move(entry);
    }

    if (immediate.on_reaped) {
        asio::post(ioc_, [dispatch = std::move(immediate)]() {
            dispatch.on_reaped(dispatch.wstatus);
        });
    }
}

void Child_Reaper::wait_signal()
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

        wait_signal();
    }

    reap_all();
}

void Child_Reaper::reap_all()
{
    std::vector<Dispatch> dispatches;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        for (auto it = watchers_.begin(); it != watchers_.end(); ) {
            Dispatch item;
            const bool done = reap_entry_locked(it->second, item);
            if (item.on_reaped)
                dispatches.push_back(std::move(item));

            if (done)
                it = watchers_.erase(it);
            else
                ++it;
        }
    }

    for (auto& item : dispatches)
        item.on_reaped(item.wstatus);
}

bool Child_Reaper::reap_entry_locked(Entry& entry, Dispatch& out)
{
    while (true) {
        int status = 0;
        const pid_t ret = ::waitpid(-entry.pgid, &status, WNOHANG);

        if (ret > 0) {
            if (ret == entry.pid && !entry.leader_reaped) {
                entry.leader_reaped = true;
                out.on_reaped = std::move(entry.on_reaped);
                out.wstatus = status;
            }

            continue;
        }

        if (ret == 0)
            return false;

        // With WNOHANG and pgid > 0, ECHILD is the only possible failure.
        if (!entry.leader_reaped && entry.on_reaped) {
            entry.leader_reaped = true;
            out.on_reaped = std::move(entry.on_reaped);
            out.wstatus = invalid_wstatus;
        }

        return true;
    }
}

} // namespace: proc
