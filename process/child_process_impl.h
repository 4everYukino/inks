#ifndef CHILD_PROCESS_IMPL_H
#define CHILD_PROCESS_IMPL_H

#include "child_process.h"
#include "process_options.h"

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

class Pipe_Reader;
class Pipe_Writer;

class Child_Process_Impl final
    : public Child_Process,
      public std::enable_shared_from_this<Child_Process_Impl>
{
public:
    static std::shared_ptr<Child_Process_Impl> spawn(
        std::shared_ptr<boost::asio::io_context> ioc,
        const Process_Options& opts,
        Process_Callbacks callbacks,
        std::function<void(pid_t)> on_child_closed,
        std::error_code& ec);

    ~Child_Process_Impl() override;

    pid_t pid() const noexcept override;
    pid_t pgid() const noexcept override;
    bool running() const noexcept override;

    bool write_stdin(std::string_view data) override;
    void close_stdin() override;

    void terminate() override;
    void terminate(std::chrono::milliseconds grace) override;

    void start_io();
    void notify_reaped(int wstatus);

private:
    enum class Kill_Stage : uint8_t
    {
        none = 0,
        sigterm_sent,
        sigkill_sent,
    };

    Child_Process_Impl(std::shared_ptr<boost::asio::io_context> ioc,
                       std::chrono::milliseconds kill_grace,
                       Process_Callbacks::Exit_Fn exit_cb,
                       std::function<void(pid_t)> on_child_closed,
                       pid_t pid,
                       pid_t pgid);

    void abort_stdin();

    void on_reaped(int wstatus);
    void on_group_exit();
    void do_terminate(std::chrono::milliseconds grace);
    void schedule_kill(std::chrono::steady_clock::time_point deadline);
    void kill();
    void schedule_group_exit_check();
    void group_exit_check();

    bool group_alive() const noexcept;
    void try_finalize();

private:
    // Declared first so io_ctx_ outlives all Asio timers, descriptors, and strand_ during destruction.
    std::shared_ptr<boost::asio::io_context> io_ctx_;
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    std::chrono::milliseconds kill_grace_;
    Process_Callbacks::Exit_Fn exit_cb_;
    std::function<void(pid_t)> on_child_closed_;

    const pid_t pid_;
    const pid_t pgid_;
    std::atomic<bool> running_ {true};

    std::shared_ptr<Pipe_Writer> stdin_;
    std::shared_ptr<Pipe_Reader> stdout_;
    std::shared_ptr<Pipe_Reader> stderr_;
    boost::asio::steady_timer kill_timer_;
    boost::asio::steady_timer group_exit_timer_;

    bool leader_reaped_ = false;
    bool group_exited_ = false;
    Kill_Stage kill_stage_ = Kill_Stage::none;
    std::chrono::steady_clock::time_point kill_deadline_ {};
    int wstatus_ = invalid_wstatus;
};

} // namespace: proc

#endif
