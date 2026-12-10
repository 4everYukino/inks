#ifndef PROCESS_TEST_HELPER_H
#define PROCESS_TEST_HELPER_H

#include <cerrno>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <sys/wait.h>
#include <thread>

namespace proc_test {

inline bool exited_ok(int wstatus) noexcept
{
    return wstatus >= 0 && WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0;
}

inline size_t count_open_fds()
{
    size_t count = 0;
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd", ec)) {
        (void)entry;
        ++count;
    }

    return count;
}

inline bool is_pid_alive(pid_t pid)
{
    if (pid <= 0)
        return false;

    if (::kill(pid, 0) == 0)
        return true;

    return errno == EPERM;
}

inline bool wait_pid_gone(pid_t pid, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (!is_pid_alive(pid))
            return true;

        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    return !is_pid_alive(pid);
}

} // namespace: proc_test

#endif
