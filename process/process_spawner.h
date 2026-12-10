#ifndef PROCESS_SPAWNER_H
#define PROCESS_SPAWNER_H

#include "process_options.h"

#include <sys/types.h>
#include <unistd.h>

#include <system_error>

namespace proc {

class Unique_Fd
{
public:
    Unique_Fd() = default;

    explicit Unique_Fd(int fd) noexcept
        : fd_(fd)
    {
    }

    ~Unique_Fd()
    {
        reset();
    }

    Unique_Fd(const Unique_Fd&) = delete;
    Unique_Fd& operator=(const Unique_Fd&) = delete;

    Unique_Fd(Unique_Fd&& other) noexcept
        : fd_(other.release())
    {
    }

    Unique_Fd& operator=(Unique_Fd&& other) noexcept
    {
        if (this != &other)
            reset(other.release());

        return *this;
    }

    int get() const noexcept { return fd_; }
    bool valid() const noexcept { return fd_ >= 0; }

    int release() noexcept
    {
        const int old = fd_;
        fd_ = -1;
        return old;
    }

    void reset(int next = -1) noexcept
    {
        if (fd_ >= 0)
            ::close(fd_);

        fd_ = next;
    }

private:
    int fd_ = -1;
};

struct Spawned_Process
{
    pid_t pid = -1;
    pid_t pgid = -1;
    Unique_Fd stdin_fd;
    Unique_Fd stdout_fd;
    Unique_Fd stderr_fd;
};

// Spawns a child process in its own process group (pgid == pid) with O_NONBLOCK pipes.
bool spawn_posix_process(const Process_Options& opts,
                         Spawned_Process& out,
                         std::error_code& ec);

// Kills and synchronously reaps a just-spawned child when post-spawn setup fails.
void terminate_and_reap_spawn_failure(pid_t pid, pid_t pgid) noexcept;

} // namespace: proc

#endif
