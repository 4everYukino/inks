#ifndef PROCESS_CHILD_REAPER_H
#define PROCESS_CHILD_REAPER_H

#include "process_options.h"

#include <sys/types.h>

#include <functional>
#include <mutex>
#include <unordered_map>

#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>

namespace proc {

class Child_Reaper
{
public:
    using Reap_Fn = std::function<void(int wstatus)>;

    explicit Child_Reaper(boost::asio::io_context& ioc);
    ~Child_Reaper();

    Child_Reaper(const Child_Reaper&) = delete;
    Child_Reaper& operator=(const Child_Reaper&) = delete;

    bool start();
    void stop();

    // Thread-safe: watches process group `pgid` (with leader `pid`).
    // Combined with PR_SET_CHILD_SUBREAPER, waitpid(-pgid, WNOHANG) reaps both the
    // direct child and any reparented descendants in the same process group.
    void watch(pid_t pid,
               pid_t pgid,
               Reap_Fn on_reaped);

private:
    struct Entry
    {
        pid_t pid = -1;
        pid_t pgid = -1;
        bool leader_reaped = false;
        Reap_Fn on_reaped;
    };

    struct Dispatch
    {
        Reap_Fn on_reaped;
        int wstatus = invalid_wstatus;
    };

    void wait_signal();
    void on_sigchld(const boost::system::error_code& ec, int signo);
    void reap_all();

    // Returns true if the entry has no more children (ECHILD) and should be erased.
    static bool reap_entry_locked(Entry& entry, Dispatch& out);

private:
    boost::asio::io_context& ioc_;
    boost::asio::signal_set signals_;

    std::mutex mtx_;
    bool running_ = false;
    std::unordered_map<pid_t, Entry> watchers_;
};

} // namespace: proc

#endif
