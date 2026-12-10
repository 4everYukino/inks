#ifndef PROCESS_CHILD_REAPER_H
#define PROCESS_CHILD_REAPER_H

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
    using Reap_Callback = std::function<void(int raw_status, bool status_valid)>;
    using Group_Callback = std::function<void()>;

    explicit Child_Reaper(boost::asio::io_context& ioc);
    ~Child_Reaper();

    Child_Reaper(const Child_Reaper&) = delete;
    Child_Reaper& operator=(const Child_Reaper&) = delete;

    void start();
    void stop();

    // Thread-safe: watches process group `pgid` (with leader `leader_pid`).
    // Combined with PR_SET_CHILD_SUBREAPER, waitpid(-pgid, WNOHANG) reaps both the
    // direct child and any reparented descendants in the same process group.
    void watch(pid_t leader_pid,
               pid_t pgid,
               Reap_Callback on_leader_reaped,
               Group_Callback on_group_changed = nullptr);

private:
    struct Watcher_Entry
    {
        pid_t leader_pid = -1;
        pid_t pgid = -1;
        bool leader_reaped = false;
        Reap_Callback on_leader_reaped;
        Group_Callback on_group_changed;
    };

    struct Pending_Dispatch
    {
        Reap_Callback leader_cb;
        int raw_status = 0;
        bool status_valid = false;
        Group_Callback group_cb;
    };

    void arm_signal_wait();
    void on_sigchld(const boost::system::error_code& ec, int signo);
    void reap_all();

    // Returns true if the entry has no more children (ECHILD) and should be erased.
    static bool reap_entry_locked(Watcher_Entry& entry, Pending_Dispatch& out);

private:
    boost::asio::io_context& ioc_;
    boost::asio::signal_set signals_;

    std::mutex mtx_;
    bool running_ = false;
    std::unordered_map<pid_t, Watcher_Entry> watchers_;
};

} // namespace: proc

#endif
