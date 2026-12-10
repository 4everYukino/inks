#include "child_process.h"

#include "process_pipes.h"
#include "process_spawner.h"

#include <cerrno>
#include <csignal>
#include <sys/wait.h>
#include <utility>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/post.hpp>
#include <spdlog/spdlog.h>

namespace asio = boost::asio;

namespace proc {

static constexpr auto group_poll_interval = std::chrono::milliseconds(20);
static constexpr size_t default_read_chunk_size = 64 * 1024;

std::shared_ptr<Child_Process> Child_Process::create_and_spawn(
    asio::io_context& ioc,
    const Process_Options& opts,
    Process_Callbacks callbacks,
    std::function<void(pid_t)> on_child_closed,
    std::error_code& ec)
{
    ec.clear();

    Spawned_Process spawned;
    if (!spawn_posix_process(opts, spawned, ec))
        return nullptr;

    Process_Options normalized = opts;
    if (normalized.io_read_chunk_size == 0)
        normalized.io_read_chunk_size = default_read_chunk_size;

    std::shared_ptr<Child_Process> child(new Child_Process(
        ioc,
        std::move(normalized),
        std::move(callbacks.on_exit),
        std::move(on_child_closed),
        spawned.pid,
        spawned.pgid
    ));

    auto fail_cleanup = [&]() -> std::shared_ptr<Child_Process> {
        terminate_and_reap_spawn_failure(spawned.pid, spawned.pgid);
        return nullptr;
    };

    if (spawned.stdin_fd.valid()) {
        child->stdin_ = std::make_shared<Async_Pipe_Writer>(ioc, child->strand_);
        if (!child->stdin_->assign(spawned.stdin_fd.get(), ec))
            return fail_cleanup();

        spawned.stdin_fd.release();
    }

    std::weak_ptr<Child_Process> weak_child = child;
    auto make_eof_cb = [weak_child]() {
        return [weak_child]() {
            if (auto locked = weak_child.lock())
                locked->try_finalize();
        };
    };

    if (spawned.stdout_fd.valid()) {
        child->stdout_ = std::make_shared<Async_Pipe_Reader>(
            ioc,
            child->strand_,
            child->opts_.io_read_chunk_size,
            std::move(callbacks.on_stdout),
            make_eof_cb()
        );
        if (!child->stdout_->assign(spawned.stdout_fd.get(), ec))
            return fail_cleanup();

        spawned.stdout_fd.release();
    }

    if (spawned.stderr_fd.valid()) {
        child->stderr_ = std::make_shared<Async_Pipe_Reader>(
            ioc,
            child->strand_,
            child->opts_.io_read_chunk_size,
            std::move(callbacks.on_stderr),
            make_eof_cb()
        );
        if (!child->stderr_->assign(spawned.stderr_fd.get(), ec))
            return fail_cleanup();

        spawned.stderr_fd.release();
    }

    spdlog::debug("Spawned child process '{}' pid={} pgid={}",
                  child->opts_.exe, spawned.pid, spawned.pgid);
    return child;
}

Child_Process::Child_Process(asio::io_context& ioc,
                             Process_Options opts,
                             Process_Callbacks::Exit_Callback exit_cb,
                             std::function<void(pid_t)> on_child_closed,
                             pid_t pid,
                             pid_t pgid)
    : strand_(asio::make_strand(ioc)),
      opts_(std::move(opts)),
      exit_cb_(std::move(exit_cb)),
      on_child_closed_(std::move(on_child_closed)),
      pid_(pid),
      pgid_(pgid),
      kill_timer_(ioc),
      group_poll_timer_(ioc)
{
}

Child_Process::~Child_Process() = default;

pid_t Child_Process::pid() const noexcept
{
    return pid_;
}

pid_t Child_Process::pgid() const noexcept
{
    return pgid_;
}

bool Child_Process::is_running() const noexcept
{
    return running_.load(std::memory_order_acquire);
}

bool Child_Process::write_stdin(std::string_view data)
{
    if (!stdin_)
        return false;

    return stdin_->write(data);
}

void Child_Process::close_stdin()
{
    if (stdin_)
        stdin_->close();
}

void Child_Process::terminate()
{
    terminate(opts_.graceful_kill_timeout);
}

void Child_Process::terminate(std::chrono::milliseconds grace_timeout)
{
    asio::post(strand_, [self = shared_from_this(), grace_timeout]() {
        self->start_two_phase_kill(grace_timeout, /*mark_killed_by_engine=*/true);
    });
}

void Child_Process::start_io()
{
    asio::post(strand_, [self = shared_from_this()]() {
        self->do_start_io();
    });
}

void Child_Process::notify_reaped(int raw_status, bool status_valid)
{
    asio::post(strand_, [self = shared_from_this(), raw_status, status_valid]() {
        self->on_process_reaped(raw_status, status_valid);
    });
}

void Child_Process::notify_group_changed()
{
    asio::post(strand_, [self = shared_from_this()]() {
        self->on_group_changed();
    });
}

void Child_Process::do_start_io()
{
    if (stdout_)
        stdout_->start_on_strand();

    if (stderr_)
        stderr_->start_on_strand();
}

void Child_Process::abort_stdin()
{
    if (stdin_)
        stdin_->abort_on_strand();
}

void Child_Process::on_process_reaped(int raw_status, bool status_valid)
{
    if (leader_reaped_)
        return;

    leader_reaped_ = true;

    if (status_valid) {
        if (WIFEXITED(raw_status)) {
            exit_status_.kind = Process_Exit_Status::Kind::exited;
            exit_status_.exit_code = WEXITSTATUS(raw_status);
        } else if (WIFSIGNALED(raw_status)) {
            exit_status_.kind = Process_Exit_Status::Kind::signaled;
            exit_status_.term_signal = WTERMSIG(raw_status);
        } else {
            exit_status_.kind = Process_Exit_Status::Kind::unknown;
        }
    } else {
        exit_status_.kind = Process_Exit_Status::Kind::unknown;
    }

    abort_stdin();

    if (!is_group_alive()) {
        group_empty_ = true;
        kill_timer_.cancel();
        group_poll_timer_.cancel();
        try_finalize();
        return;
    }

    // Direct child exited but descendants remain in the process group; clean them up cleanly.
    if (kill_stage_ == Kill_Stage::none)
        start_two_phase_kill(opts_.graceful_kill_timeout, /*mark_killed_by_engine=*/false);
    else
        arm_group_poll_timer();
}

void Child_Process::on_group_changed()
{
    if (finalizing_ || group_empty_ || !leader_reaped_)
        return;

    if (!is_group_alive()) {
        group_empty_ = true;
        kill_timer_.cancel();
        group_poll_timer_.cancel();
        try_finalize();
    }
}

void Child_Process::start_two_phase_kill(std::chrono::milliseconds grace_timeout,
                                         bool mark_killed_by_engine)
{
    if (finalizing_)
        return;

    if (mark_killed_by_engine)
        killed_by_engine_ = true;

    abort_stdin();

    if (kill_stage_ == Kill_Stage::sigkill_sent)
        return;

    if (grace_timeout <= std::chrono::milliseconds::zero()) {
        force_kill_on_strand(mark_killed_by_engine);
        return;
    }

    const auto desired_deadline = std::chrono::steady_clock::now() + grace_timeout;

    if (kill_stage_ == Kill_Stage::none) {
        kill_stage_ = Kill_Stage::sigterm_sent;

        if (pgid_ > 0 && ::killpg(pgid_, SIGTERM) != 0) {
            if (errno == ESRCH && leader_reaped_) {
                group_empty_ = true;
                try_finalize();
                return;
            }

            if (errno != ESRCH)
                spdlog::warn("killpg({}, SIGTERM) failed: errno={}", pgid_, errno);
        }

        arm_kill_timer(desired_deadline, mark_killed_by_engine);
    } else if (desired_deadline < kill_deadline_) {
        // Honor a tighter grace timeout (e.g. engine.stop() after a longer manual terminate()).
        arm_kill_timer(desired_deadline, mark_killed_by_engine);
    }

    if (leader_reaped_)
        arm_group_poll_timer();
}

void Child_Process::arm_kill_timer(std::chrono::steady_clock::time_point deadline,
                                   bool mark_killed_by_engine)
{
    kill_deadline_ = deadline;
    kill_timer_.expires_at(deadline);
    kill_timer_.async_wait(
        asio::bind_executor(
            strand_,
            [self = shared_from_this(), mark_killed_by_engine](const boost::system::error_code& ec) {
                if (ec == asio::error::operation_aborted)
                    return;

                self->force_kill_on_strand(mark_killed_by_engine);
            }
        )
    );
}

void Child_Process::force_kill_on_strand(bool mark_killed_by_engine)
{
    if (finalizing_)
        return;

    if (mark_killed_by_engine)
        killed_by_engine_ = true;

    abort_stdin();
    kill_timer_.cancel();
    kill_stage_ = Kill_Stage::sigkill_sent;

    if (pgid_ > 0 && ::killpg(pgid_, SIGKILL) != 0) {
        if (errno == ESRCH && leader_reaped_) {
            group_empty_ = true;
            group_poll_timer_.cancel();
            try_finalize();
            return;
        }

        if (errno != ESRCH)
            spdlog::warn("killpg({}, SIGKILL) failed: errno={}", pgid_, errno);
    }

    if (leader_reaped_)
        arm_group_poll_timer();
}

void Child_Process::arm_group_poll_timer()
{
    if (finalizing_ || group_empty_)
        return;

    group_poll_timer_.expires_after(group_poll_interval);
    group_poll_timer_.async_wait(
        asio::bind_executor(
            strand_,
            [self = shared_from_this()](const boost::system::error_code& ec) {
                self->on_group_poll(ec);
            }
        )
    );
}

void Child_Process::on_group_poll(const boost::system::error_code& ec)
{
    if (ec == asio::error::operation_aborted || finalizing_ || group_empty_)
        return;

    if (!is_group_alive()) {
        group_empty_ = true;
        kill_timer_.cancel();
        try_finalize();
        return;
    }

    arm_group_poll_timer();
}

bool Child_Process::is_group_alive() const noexcept
{
    if (pgid_ <= 0)
        return false;

    if (::killpg(pgid_, 0) == 0)
        return true;

    return errno == EPERM;
}

void Child_Process::try_finalize()
{
    if (finalizing_)
        return;

    const bool stdout_done = (!stdout_ || stdout_->is_done());
    const bool stderr_done = (!stderr_ || stderr_->is_done());
    if (!leader_reaped_ || !group_empty_ || !stdout_done || !stderr_done)
        return;

    finalizing_ = true;
    running_.store(false, std::memory_order_release);

    kill_timer_.cancel();
    group_poll_timer_.cancel();
    abort_stdin();

    if (stdout_)
        stdout_->close_on_strand();

    if (stderr_)
        stderr_->close_on_strand();

    exit_status_.killed_by_engine = killed_by_engine_;

    auto exit_cb = std::move(exit_cb_);
    auto closed_cb = std::move(on_child_closed_);

    if (exit_cb)
        exit_cb(exit_status_);

    if (closed_cb)
        closed_cb(pid_);
}

} // namespace: proc
