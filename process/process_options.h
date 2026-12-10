#ifndef PROCESS_OPTIONS_H
#define PROCESS_OPTIONS_H

#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace proc {

// Sentinel returned via Exit_Fn when waitpid(2) cannot retrieve a child's status (ECHILD).
// All valid Linux waitpid wstatus values are non-negative.
inline constexpr int invalid_wstatus = -1;

struct Process_Options
{
    // Executable path or command name (resolved via PATH when it has no '/').
    std::string exe;

    // Arguments passed after argv[0] (argv[0] is populated from `exe`).
    std::vector<std::string> args;

    // Environment variables to set (overlays parent environment when `inherit_env` is true).
    std::map<std::string, std::string> envs;

    bool inherit_env = true;

    // Optional child working directory; empty inherits parent's cwd.
    std::string cwd;

    // When false, the stream is redirected to /dev/null without allocating a pipe.
    bool pipe_stdin = false;
    bool pipe_stdout = true;
    bool pipe_stderr = true;

    // Fixed reusable read buffer size for stdout/stderr async reads.
    size_t read_buf_size = 64 * 1024;

    // Grace period between SIGTERM and SIGKILL for process-group termination.
    std::chrono::milliseconds kill_grace {3000};
};

struct Process_Callbacks
{
    using Output_Fn = std::function<void(std::string_view)>;

    // Receives raw POSIX waitpid(2) wstatus (decode via WIFEXITED/WEXITSTATUS/WIFSIGNALED/WTERMSIG),
    // or `invalid_wstatus` (-1) if the child status could not be reaped (ECHILD).
    using Exit_Fn = std::function<void(int wstatus)>;

    Output_Fn on_stdout;
    Output_Fn on_stderr;

    // Invoked exactly once after the process group has exited and stdout/stderr reach EOF.
    Exit_Fn on_exit;
};

} // namespace: proc

#endif
