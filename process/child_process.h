#ifndef CHILD_PROCESS_H
#define CHILD_PROCESS_H

#include "process_options.h"

#include <sys/types.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <system_error>

#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

namespace proc {

class Async_Pipe_Reader;
class Async_Pipe_Writer;
class Process_Engine;

class Child_Process : public std::enable_shared_from_this<Child_Process>
{
public:
    ~Child_Process();

    Child_Process(const Child_Process&) = delete;
    Child_Process& operator=(const Child_Process&) = delete;

    pid_t pid() const noexcept;
    pid_t pgid() const noexcept;
    bool is_running() const noexcept;

    // Thread-safe, non-blocking async stdin write using reusable double buffers.
    // Returns false if stdin is disabled, already closed, or the process has exited.
    bool write_stdin(std::string_view data);

    // Gracefully closes stdin once all previously buffered bytes have been written.
    void close_stdin();

    // Non-blocking two-phase process-group termination (SIGTERM -> grace -> SIGKILL).
    // Passing grace_timeout <= 0ms sends SIGKILL immediately.
    void terminate();
    void terminate(std::chrono::milliseconds grace_timeout);

private:
    friend class Process_Engine;

    enum class Kill_Stage : uint8_t
    {
        none = 0,
        sigterm_sent,
        sigkill_sent,
    };

    static std::shared_ptr<Child_Process> create_and_spawn(
        boost::asio::io_context& ioc,
        const Process_Options& opts,
        Process_Callbacks callbacks,
        std::function<void(pid_t)> on_child_closed,
        std::error_code& ec);

    Child_Process(boost::asio::io_context& ioc,
                  Process_Options opts,
                  Process_Callbacks::Exit_Callback exit_cb,
                  std::function<void(pid_t)> on_child_closed,
                  pid_t pid,
                  pid_t pgid);

    void start_io();
    void notify_reaped(int raw_status, bool status_valid);
    void notify_group_changed();

    void do_start_io();
    void abort_stdin();

    void on_process_reaped(int raw_status, bool status_valid);
    void on_group_changed();
    void start_two_phase_kill(std::chrono::milliseconds grace_timeout, bool mark_killed_by_engine);
    void arm_kill_timer(std::chrono::steady_clock::time_point deadline, bool mark_killed_by_engine);
    void force_kill_on_strand(bool mark_killed_by_engine);
    void arm_group_poll_timer();
    void on_group_poll(const boost::system::error_code& ec);

    bool is_group_alive() const noexcept;
    void try_finalize();

private:
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    Process_Options opts_;
    Process_Callbacks::Exit_Callback exit_cb_;
    std::function<void(pid_t)> on_child_closed_;

    pid_t pid_ = -1;
    pid_t pgid_ = -1;
    std::atomic<bool> running_ {true};

    std::shared_ptr<Async_Pipe_Writer> stdin_;
    std::shared_ptr<Async_Pipe_Reader> stdout_;
    std::shared_ptr<Async_Pipe_Reader> stderr_;
    boost::asio::steady_timer kill_timer_;
    boost::asio::steady_timer group_poll_timer_;

    bool leader_reaped_ = false;
    bool group_empty_ = false;
    bool finalizing_ = false;
    bool killed_by_engine_ = false;
    Kill_Stage kill_stage_ = Kill_Stage::none;
    std::chrono::steady_clock::time_point kill_deadline_ {};
    Process_Exit_Status exit_status_;
};

} // namespace: proc

#endif
