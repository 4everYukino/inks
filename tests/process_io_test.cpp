#include "process/child_process.h"
#include "process/process_engine.h"
#include "process/process_options.h"
#include "process_test_helper.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <future>
#include <mutex>
#include <string>
#include <sys/wait.h>
#include <thread>

using proc::Process_Callbacks;
using proc::Process_Engine;
using proc::Process_Options;
using proc_test::count_open_fds;
using proc_test::exited_ok;

TEST(ProcessEngineTest, BasicStdoutStderrExitCodeEnvAndWorkingDir)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    Process_Options opts;
    opts.exe = "/bin/sh";
    opts.args = {
        "-c",
        "printf 'out:%s:%s\\n' \"$CUSTOM_VAR\" \"$(pwd)\"; "
        "printf 'err:line\\n' >&2; "
        "exit 42"
    };
    opts.envs["CUSTOM_VAR"] = "inks_val";
    opts.cwd = "/tmp";
    opts.pipe_stdin = false;
    opts.pipe_stdout = true;
    opts.pipe_stderr = true;

    std::mutex out_mtx;
    std::string stdout_data;
    std::string stderr_data;

    std::promise<int> exit_promise;
    auto exit_future = exit_promise.get_future();

    Process_Callbacks cbs;
    cbs.on_stdout = [&](std::string_view chunk) {
        std::lock_guard<std::mutex> lock(out_mtx);
        stdout_data.append(chunk);
    };
    cbs.on_stderr = [&](std::string_view chunk) {
        std::lock_guard<std::mutex> lock(out_mtx);
        stderr_data.append(chunk);
    };
    cbs.on_exit = [&](int wstatus) {
        exit_promise.set_value(wstatus);
    };

    std::error_code ec;
    auto child = engine.spawn(opts, std::move(cbs), ec);
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_NE(child, nullptr);
    EXPECT_GT(child->pid(), 0);
    EXPECT_EQ(child->pgid(), child->pid());

    ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    const int wstatus = exit_future.get();

    EXPECT_TRUE(WIFEXITED(wstatus));
    EXPECT_EQ(WEXITSTATUS(wstatus), 42);
    EXPECT_FALSE(child->running());

    // Output must be fully drained before on_exit fired.
    EXPECT_EQ(stdout_data, "out:inks_val:/tmp\n");
    EXPECT_EQ(stderr_data, "err:line\n");

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (engine.active_count() > 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

    EXPECT_EQ(engine.active_count(), 0u);
    engine.stop();
}

TEST(ProcessEngineTest, SpawnFailureReportsErrnoWithoutLeakingFds)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    const size_t baseline_fds = count_open_fds();

    {
        Process_Options bad_exe;
        bad_exe.exe = "/nonexistent/binary/path_inks_test";
        bad_exe.pipe_stdin = true;
        bad_exe.pipe_stdout = true;
        bad_exe.pipe_stderr = true;

        std::error_code ec;
        auto child = engine.spawn(bad_exe, Process_Callbacks{}, ec);
        EXPECT_EQ(child, nullptr);
        EXPECT_EQ(ec.value(), ENOENT);
    }

    {
        Process_Options bad_cwd;
        bad_cwd.exe = "/bin/true";
        bad_cwd.cwd = "/nonexistent/cwd/path_inks_test";
        bad_cwd.pipe_stdin = true;

        std::error_code ec;
        auto child = engine.spawn(bad_cwd, Process_Callbacks{}, ec);
        EXPECT_EQ(child, nullptr);
        EXPECT_EQ(ec.value(), ENOENT);
    }

    EXPECT_EQ(engine.active_count(), 0u);
    EXPECT_EQ(count_open_fds(), baseline_fds);

    engine.stop();
}

TEST(ProcessEngineTest, BidirectionalStreamingLargePayloadNoDeadlock)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    // 8 MiB exceeds the Linux 64 KiB pipe buffer by 128x; synchronous writes would deadlock `cat`.
    static constexpr size_t total_bytes = 8 * 1024 * 1024;
    static constexpr size_t slice_bytes = 16 * 1024;
    std::string expected;
    expected.resize(total_bytes);
    for (size_t i = 0; i < total_bytes; ++i)
        expected[i] = static_cast<char>('A' + (i % 26));

    std::mutex out_mtx;
    std::string received;
    received.reserve(total_bytes);

    std::promise<int> exit_promise;
    auto exit_future = exit_promise.get_future();

    Process_Options opts;
    opts.exe = "cat";
    opts.pipe_stdin = true;
    opts.pipe_stdout = true;
    opts.pipe_stderr = false;
    opts.read_buf_size = 16 * 1024;

    Process_Callbacks cbs;
    cbs.on_stdout = [&](std::string_view chunk) {
        std::lock_guard<std::mutex> lock(out_mtx);
        received.append(chunk);
    };
    cbs.on_exit = [&](int wstatus) {
        exit_promise.set_value(wstatus);
    };

    std::error_code ec;
    auto child = engine.spawn(opts, std::move(cbs), ec);
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_NE(child, nullptr);

    // Stream input from an external producer thread into double-buffered stdin.
    std::promise<bool> write_done_promise;
    auto write_done_future = write_done_promise.get_future();

    std::thread producer([&]() {
        size_t offset = 0;
        while (offset < expected.size()) {
            const size_t n = std::min(slice_bytes, expected.size() - offset);
            const std::string_view slice(expected.data() + offset, n);
            if (!child->write_stdin(slice)) {
                write_done_promise.set_value(false);
                return;
            }

            offset += n;
        }

        child->close_stdin();
        write_done_promise.set_value(true);
    });

    ASSERT_EQ(write_done_future.wait_for(std::chrono::seconds(15)), std::future_status::ready);
    EXPECT_TRUE(write_done_future.get());
    producer.join();

    ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(15)), std::future_status::ready);
    EXPECT_TRUE(exited_ok(exit_future.get()));

    EXPECT_EQ(received.size(), expected.size());
    EXPECT_EQ(received, expected);

    engine.stop();
}

TEST(ProcessEngineTest, BrokenPipeOnEarlyChildExitDoesNotCrashHost)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    Process_Options opts;
    opts.exe = "/bin/true";
    opts.pipe_stdin = true;
    opts.pipe_stdout = false;
    opts.pipe_stderr = false;

    std::promise<int> exit_promise;
    auto exit_future = exit_promise.get_future();

    Process_Callbacks cbs;
    cbs.on_exit = [&](int wstatus) {
        exit_promise.set_value(wstatus);
    };

    std::error_code ec;
    auto child = engine.spawn(opts, std::move(cbs), ec);
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_NE(child, nullptr);

    ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_TRUE(exited_ok(exit_future.get()));

    // Writing after child exited must cleanly return false without SIGPIPE.
    const std::string payload(1024, 'x');
    EXPECT_FALSE(child->write_stdin(payload));

    engine.stop();
}
