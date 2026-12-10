#ifndef PROCESS_OPTIONS_H
#define PROCESS_OPTIONS_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace proc {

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
    std::string working_dir;

    // When false, the stream is redirected to /dev/null without allocating a pipe.
    bool enable_stdin = false;
    bool enable_stdout = true;
    bool enable_stderr = true;

    // Fixed reusable read buffer size for stdout/stderr async reads.
    size_t io_read_chunk_size = 64 * 1024;

    // Grace period between SIGTERM and SIGKILL for process-group termination.
    std::chrono::milliseconds graceful_kill_timeout {3000};
};

struct Process_Exit_Status
{
    enum class Kind : uint8_t
    {
        exited = 0,
        signaled,
        unknown,
    };

    Kind kind = Kind::unknown;
    int exit_code = -1;     // Valid when kind == Kind::exited (WEXITSTATUS).
    int term_signal = 0;    // Valid when kind == Kind::signaled (WTERMSIG).
    bool killed_by_engine = false;

    bool ok() const noexcept
    {
        return kind == Kind::exited && exit_code == 0;
    }
};

struct Process_Callbacks
{
    using Output_Callback = std::function<void(std::string_view)>;
    using Exit_Callback = std::function<void(const Process_Exit_Status&)>;

    Output_Callback on_stdout;
    Output_Callback on_stderr;

    // Invoked exactly once after the process group has exited and stdout/stderr reach EOF.
    Exit_Callback on_exit;
};

} // namespace: proc

#endif
