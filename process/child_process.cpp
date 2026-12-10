#include "child_process_impl.h"

#include "process_pipes.h"
#include "process_spawner.h"

#include <cerrno>
#include <csignal>
#include <utility>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/post.hpp>
#include <spdlog/spdlog.h>

namespace asio = boost::asio;

namespace proc {

static constexpr auto group_exit_check_interval = std::chrono::milliseconds(20);
static constexpr size_t default_read_buf_size = 64 * 1024;

std::shared_ptr<Child_Process_Impl> Child_Process_Impl::spawn(
    std::shared_ptr<asio::io_context> ioc,
    const Process_Options& opts,
    Process_Callbacks callbacks,
    std::function<void(pid_t)> on_child_closed,
    std::error_code& ec)
{
    ec.clear();

    Spawn_Result spawned;
    if (!proc::spawn(opts, spawned, ec))
        return nullptr;

    const size_t read_buf_size =
        (opts.read_buf_size > 0) ? opts.read_buf_size : default_read_buf_size;

    std::shared_ptr<Child_Process_Impl> child(new Child_Process_Impl(
        std::move(ioc),
        opts.kill_grace,
        std::move(callbacks.on_exit),
        std::move(on_child_closed),
        spawned.pid,
        spawned.pgid
    ));

    auto fail_cleanup = [&]() -> std::shared_ptr<Child_Process_Impl> {
        kill_and_reap(spawned.pid, spawned.pgid);
        return nullptr;
    };

    if (spawned.stdin_fd.valid()) {
        child->stdin_ = std::make_shared<Pipe_Writer>(*child->io_ctx_, child->strand_);
        if (!child->stdin_->assign(spawned.stdin_fd.get(), ec))
            return fail_cleanup();

        spawned.stdin_fd.release();
    }

    std::weak_ptr<Child_Process_Impl> weak_child = child;
    auto make_eof_cb = [weak_child]() {
        return [weak_child]() {
            if (auto locked = weak_child.lock())
                locked->try_finalize();
        };
    };

    if (spawned.stdout_fd.valid()) {
        child->stdout_ = std::make_shared<Pipe_Reader>(
            *child->io_ctx_,
            child->strand_,
            read_buf_size,
            std::move(callbacks.on_stdout),
            make_eof_cb()
        );
        if (!child->stdout_->assign(spawned.stdout_fd.get(), ec))
            return fail_cleanup();

        spawned.stdout_fd.release();
    }

    if (spawned.stderr_fd.valid()) {
        child->stderr_ = std::make_shared<Pipe_Reader>(
            *child->io_ctx_,
            child->strand_,
            read_buf_size,
            std::move(callbacks.on_stderr),
            make_eof_cb()
        );
        if (!child->stderr_->assign(spawned.stderr_fd.get(), ec))
            return fail_cleanup();

        spawned.stderr_fd.release();
    }

    spdlog::debug("Spawned child process '{}' pid={} pgid={}",
                  opts.exe, spawned.pid, spawned.pgid);
    return child;
}

Child_Process_Impl::Child_Process_Impl(std::shared_ptr<asio::io_context> ioc,
                                       std::chrono::milliseconds kill_grace,
                                       Process_Callbacks::Exit_Fn exit_cb,
                                       std::function<void(pid_t)> on_child_closed,
                                       pid_t pid,
                                       pid_t pgid)
    : io_ctx_(std::move(ioc)),
      strand_(asio::make_strand(*io_ctx_)),
      kill_grace_(kill_grace),
      exit_cb_(std::move(exit_cb)),
      on_child_closed_(std::move(on_child_closed)),
      pid_(pid),
      pgid_(pgid),
      kill_timer_(*io_ctx_),
      group_exit_timer_(*io_ctx_)
{
}

Child_Process_Impl::~Child_Process_Impl() = default;

pid_t Child_Process_Impl::pid() const noexcept
{
    return pid_;
}

pid_t Child_Process_Impl::pgid() const noexcept
{
    return pgid_;
}

bool Child_Process_Impl::running() const noexcept
{
    return running_.load(std::memory_order_acquire);
}

bool Child_Process_Impl::write_stdin(std::string_view data)
{
    if (!stdin_ || io_ctx_->stopped())
        return false;

    return stdin_->write(data);
}

void Child_Process_Impl::close_stdin()
{
    if (!stdin_ || io_ctx_->stopped())
        return;

    stdin_->close();
}

void Child_Process_Impl::terminate()
{
    terminate(kill_grace_);
}

void Child_Process_Impl::terminate(std::chrono::milliseconds grace)
{
    if (!running() || io_ctx_->stopped())
        return;

    asio::post(strand_, [weak = weak_from_this(), grace]() {
        if (auto self = weak.lock())
            self->do_terminate(grace);
    });
}

void Child_Process_Impl::start_io()
{
    if (!stdout_ && !stderr_)
        return;

    asio::post(strand_, [weak = weak_from_this()]() {
        auto self = weak.lock();
        if (!self)
            return;

        if (self->stdout_)
            self->stdout_->start();

        if (self->stderr_)
            self->stderr_->start();
    });
}

void Child_Process_Impl::notify_reaped(int wstatus)
{
    asio::post(strand_, [weak = weak_from_this(), wstatus]() {
        if (auto self = weak.lock())
            self->on_reaped(wstatus);
    });
}

void Child_Process_Impl::abort_stdin()
{
    if (stdin_)
        stdin_->abort();
}

void Child_Process_Impl::on_reaped(int wstatus)
{
    if (leader_reaped_)
        return;

    leader_reaped_ = true;
    wstatus_ = wstatus;

    abort_stdin();

    if (!group_alive()) {
        on_group_exit();
        return;
    }

    // Direct child exited but descendants remain in the process group; clean them up cleanly.
    if (kill_stage_ == Kill_Stage::none)
        do_terminate(kill_grace_);

    schedule_group_exit_check();
}

void Child_Process_Impl::on_group_exit()
{
    group_exited_ = true;
    kill_timer_.cancel();
    group_exit_timer_.cancel();
    try_finalize();
}

void Child_Process_Impl::do_terminate(std::chrono::milliseconds grace)
{
    if (group_exited_)
        return;

    abort_stdin();

    if (kill_stage_ == Kill_Stage::sigkill_sent)
        return;

    if (grace <= std::chrono::milliseconds::zero()) {
        kill();
        return;
    }

    const auto desired_deadline = std::chrono::steady_clock::now() + grace;

    if (kill_stage_ == Kill_Stage::none) {
        kill_stage_ = Kill_Stage::sigterm_sent;

        if (::killpg(pgid_, SIGTERM) != 0) {
            if (errno == ESRCH && leader_reaped_) {
                on_group_exit();
                return;
            }

            if (errno != ESRCH)
                spdlog::warn("killpg({}, SIGTERM) failed: errno={}", pgid_, errno);
        }

        schedule_kill(desired_deadline);
    } else if (desired_deadline < kill_deadline_) {
        // Honor a tighter grace period (e.g. engine.stop() after a longer manual terminate()).
        schedule_kill(desired_deadline);
    }
}

void Child_Process_Impl::schedule_kill(std::chrono::steady_clock::time_point deadline)
{
    kill_deadline_ = deadline;
    kill_timer_.expires_at(deadline);
    kill_timer_.async_wait(
        asio::bind_executor(
            strand_,
            [weak = weak_from_this()](const boost::system::error_code& ec) {
                if (ec)
                    return;

                if (auto self = weak.lock())
                    self->kill();
            }
        )
    );
}

void Child_Process_Impl::kill()
{
    if (group_exited_ || kill_stage_ == Kill_Stage::sigkill_sent)
        return;

    kill_timer_.cancel();
    kill_stage_ = Kill_Stage::sigkill_sent;

    if (::killpg(pgid_, SIGKILL) != 0) {
        if (errno == ESRCH && leader_reaped_) {
            on_group_exit();
            return;
        }

        if (errno != ESRCH)
            spdlog::warn("killpg({}, SIGKILL) failed: errno={}", pgid_, errno);
    }
}

void Child_Process_Impl::schedule_group_exit_check()
{
    if (group_exited_)
        return;

    group_exit_timer_.expires_after(group_exit_check_interval);
    group_exit_timer_.async_wait(
        asio::bind_executor(
            strand_,
            [weak = weak_from_this()](const boost::system::error_code& ec) {
                if (ec)
                    return;

                if (auto self = weak.lock())
                    self->group_exit_check();
            }
        )
    );
}

void Child_Process_Impl::group_exit_check()
{
    if (group_exited_)
        return;

    if (!group_alive()) {
        on_group_exit();
        return;
    }

    schedule_group_exit_check();
}

bool Child_Process_Impl::group_alive() const noexcept
{
    if (::killpg(pgid_, 0) == 0)
        return true;

    return errno == EPERM;
}

void Child_Process_Impl::try_finalize()
{
    if (!running_.load(std::memory_order_relaxed))
        return;

    const bool stdout_done = (!stdout_ || stdout_->done());
    const bool stderr_done = (!stderr_ || stderr_->done());
    if (!leader_reaped_ || !group_exited_ || !stdout_done || !stderr_done)
        return;

    running_.store(false, std::memory_order_release);

    auto exit_cb = std::move(exit_cb_);
    auto closed_cb = std::move(on_child_closed_);

    if (exit_cb)
        exit_cb(wstatus_);

    if (closed_cb)
        closed_cb(pid_);
}

} // namespace: proc
