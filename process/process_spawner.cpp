#include "process_spawner.h"

#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <map>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <unistd.h>
#include <utility>
#include <vector>

extern char** environ;

namespace proc {

static bool create_cloexec_pipe(Unique_Fd& read_end, Unique_Fd& write_end) noexcept
{
    int fds[2] = {-1, -1};
    if (::pipe2(fds, O_CLOEXEC) != 0)
        return false;

    read_end.reset(fds[0]);
    write_end.reset(fds[1]);
    return true;
}

static bool set_nonblocking(int fd) noexcept
{
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0)
        return false;

    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

[[noreturn]] static void child_fail_and_exit(int err_fd, int err) noexcept
{
    const char* ptr = reinterpret_cast<const char*>(&err);
    size_t written = 0;

    while (written < sizeof(err)) {
        const ssize_t n = ::write(err_fd, ptr + written, sizeof(err) - written);
        if (n > 0) {
            written += static_cast<size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            break;
        }
    }

    ::_exit(127);
}

// Relocates any FD in [0, 2] to >= 3 (preserving O_CLOEXEC) so dup2 onto stdio cannot clobber it.
static int child_move_above_stdio(int fd, int err_fd) noexcept
{
    if (fd < 0 || fd > STDERR_FILENO)
        return fd;

    const int moved = ::fcntl(fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
    if (moved < 0) {
        if (err_fd >= 0)
            child_fail_and_exit(err_fd, errno);

        ::_exit(127);
    }

    ::close(fd);
    return moved;
}

static void child_redirect_fd(int src_fd, int target_fd, int devnull_flags, int err_fd) noexcept
{
    int fd = src_fd;
    const bool opened_devnull = (fd < 0);

    if (opened_devnull) {
        do {
            fd = ::open("/dev/null", devnull_flags | O_CLOEXEC);
        } while (fd < 0 && errno == EINTR);

        if (fd < 0)
            child_fail_and_exit(err_fd, errno);
    }

    if (fd == target_fd) {
        const int flags = ::fcntl(target_fd, F_GETFD, 0);
        if (flags < 0 || ::fcntl(target_fd, F_SETFD, flags & ~FD_CLOEXEC) < 0)
            child_fail_and_exit(err_fd, errno);

        return;
    }

    while (::dup2(fd, target_fd) < 0) {
        if (errno != EINTR)
            child_fail_and_exit(err_fd, errno);
    }

    if (opened_devnull)
        ::close(fd);
}

static void reap_failed_child(pid_t pid) noexcept
{
    int status = 0;
    while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
}

void terminate_and_reap_spawn_failure(pid_t pid, pid_t pgid) noexcept
{
    if (pgid > 0)
        (void)::killpg(pgid, SIGKILL);

    if (pid > 0)
        reap_failed_child(pid);
}

bool spawn_posix_process(const Process_Options& opts,
                         Spawned_Process& out,
                         std::error_code& ec)
{
    out = Spawned_Process{};
    ec.clear();

    if (opts.exe.empty()) {
        ec = std::make_error_code(std::errc::invalid_argument);
        return false;
    }

    // Build argv and envp entirely before fork() so the child remains strictly async-signal-safe.
    std::vector<std::string> argv_storage;
    argv_storage.reserve(1 + opts.args.size());
    argv_storage.push_back(opts.exe);
    for (const auto& arg : opts.args)
        argv_storage.push_back(arg);

    std::vector<char*> argv_ptrs;
    argv_ptrs.reserve(argv_storage.size() + 1);
    for (auto& s : argv_storage)
        argv_ptrs.push_back(s.data());
    argv_ptrs.push_back(nullptr);

    std::map<std::string, std::string> merged_envs;
    if (opts.inherit_env && environ != nullptr) {
        for (char** env = environ; *env != nullptr; ++env) {
            const std::string_view entry(*env);
            const size_t eq = entry.find('=');
            if (eq != std::string_view::npos) {
                merged_envs.emplace(std::string(entry.substr(0, eq)),
                                    std::string(entry.substr(eq + 1)));
            }
        }
    }

    for (const auto& [k, v] : opts.envs)
        merged_envs[k] = v;

    std::vector<std::string> env_storage;
    env_storage.reserve(merged_envs.size());
    for (const auto& [k, v] : merged_envs) {
        std::string item;
        item.reserve(k.size() + 1 + v.size());
        item.append(k);
        item.push_back('=');
        item.append(v);
        env_storage.push_back(std::move(item));
    }

    std::vector<char*> env_ptrs;
    env_ptrs.reserve(env_storage.size() + 1);
    for (auto& s : env_storage)
        env_ptrs.push_back(s.data());
    env_ptrs.push_back(nullptr);

    const char* const exe_cstr = opts.exe.c_str();
    const char* const cwd_cstr = opts.working_dir.empty() ? nullptr : opts.working_dir.c_str();
    const bool use_path = (opts.exe.find('/') == std::string::npos);

    Unique_Fd exec_err_r;
    Unique_Fd exec_err_w;
    Unique_Fd stdin_r;
    Unique_Fd stdin_w;
    Unique_Fd stdout_r;
    Unique_Fd stdout_w;
    Unique_Fd stderr_r;
    Unique_Fd stderr_w;

    if (!create_cloexec_pipe(exec_err_r, exec_err_w) ||
        (opts.enable_stdin && !create_cloexec_pipe(stdin_r, stdin_w)) ||
        (opts.enable_stdout && !create_cloexec_pipe(stdout_r, stdout_w)) ||
        (opts.enable_stderr && !create_cloexec_pipe(stderr_r, stderr_w))) {
        ec = std::error_code(errno, std::system_category());
        return false;
    }

    const pid_t pid = ::fork();
    if (pid < 0) {
        ec = std::error_code(errno, std::system_category());
        return false;
    }

    if (pid == 0) {
        // --- Child process: async-signal-safe syscalls only ---
        ::setpgid(0, 0);

        // Restore default dispositions for signals ignored/handled by parent.
        ::signal(SIGPIPE, SIG_DFL);
        ::signal(SIGCHLD, SIG_DFL);

        const int err_fd = child_move_above_stdio(exec_err_w.get(), -1);
        const int in_fd = child_move_above_stdio(stdin_r.get(), err_fd);
        const int out_fd = child_move_above_stdio(stdout_w.get(), err_fd);
        const int err_out_fd = child_move_above_stdio(stderr_w.get(), err_fd);

        child_redirect_fd(in_fd, STDIN_FILENO, O_RDONLY, err_fd);
        child_redirect_fd(out_fd, STDOUT_FILENO, O_WRONLY, err_fd);
        child_redirect_fd(err_out_fd, STDERR_FILENO, O_WRONLY, err_fd);

        if (cwd_cstr != nullptr && ::chdir(cwd_cstr) != 0)
            child_fail_and_exit(err_fd, errno);

        if (use_path)
            ::execvpe(exe_cstr, argv_ptrs.data(), env_ptrs.data());
        else
            ::execve(exe_cstr, argv_ptrs.data(), env_ptrs.data());

        child_fail_and_exit(err_fd, errno);
    }

    // --- Parent process ---
    // Close child-side ends immediately so EOF is observed properly and zero FDs leak.
    stdin_r.reset();
    stdout_w.reset();
    stderr_w.reset();
    exec_err_w.reset();

    // Mirror setpgid on parent side to close the race window before child calls setpgid.
    (void)::setpgid(pid, pid);

    int child_errno = 0;
    size_t err_bytes = 0;
    char* const err_buf = reinterpret_cast<char*>(&child_errno);

    while (err_bytes < sizeof(child_errno)) {
        const ssize_t n = ::read(exec_err_r.get(),
                                 err_buf + err_bytes,
                                 sizeof(child_errno) - err_bytes);
        if (n > 0) {
            err_bytes += static_cast<size_t>(n);
        } else if (n == 0) {
            break; // exec succeeded and O_CLOEXEC closed exec_err_w.
        } else if (errno == EINTR) {
            continue;
        } else {
            break;
        }
    }

    exec_err_r.reset();

    if (err_bytes > 0) {
        reap_failed_child(pid);
        const int err_val = (err_bytes == sizeof(child_errno)) ? child_errno : EIO;
        ec = std::error_code(err_val, std::system_category());
        return false;
    }

    if ((stdin_w.valid() && !set_nonblocking(stdin_w.get())) ||
        (stdout_r.valid() && !set_nonblocking(stdout_r.get())) ||
        (stderr_r.valid() && !set_nonblocking(stderr_r.get()))) {
        ec = std::error_code(errno, std::system_category());
        terminate_and_reap_spawn_failure(pid, pid);
        return false;
    }

    out.pid = pid;
    out.pgid = pid;
    out.stdin_fd = std::move(stdin_w);
    out.stdout_fd = std::move(stdout_r);
    out.stderr_fd = std::move(stderr_r);
    return true;
}

} // namespace: proc
