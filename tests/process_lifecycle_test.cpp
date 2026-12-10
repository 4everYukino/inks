#include "process/child_process.h"
#include "process/process_engine.h"
#include "process/process_options.h"
#include "process_test_helper.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using proc::Child_Process;
using proc::Process_Callbacks;
using proc::Process_Engine;
using proc::Process_Exit_Status;
using proc::Process_Options;
using proc_test::count_open_fds;
using proc_test::is_pid_alive;
using proc_test::wait_pid_gone;

TEST(ProcessEngineTest, TwoPhaseKillGracefulSigtermAndSigkillEscalationWithGrandchild)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    // Subcase 1: Process traps SIGTERM and exits cleanly well before grace timeout.
    {
        Process_Options opts;
        opts.exe = "/bin/sh";
        opts.args = {
            "-c",
            "trap 'echo CAUGHT_TERM; exit 0' TERM; "
            "echo READY; "
            "while true; do sleep 0.1; done"
        };
        opts.enable_stdout = true;
        opts.enable_stderr = false;

        std::mutex mtx;
        std::condition_variable cv;
        std::string output;
        bool ready = false;

        std::promise<Process_Exit_Status> exit_promise;
        auto exit_future = exit_promise.get_future();

        Process_Callbacks cbs;
        cbs.on_stdout = [&](std::string_view chunk) {
            std::lock_guard<std::mutex> lock(mtx);
            output.append(chunk);
            if (output.find("READY") != std::string::npos) {
                ready = true;
                cv.notify_one();
            }
        };
        cbs.on_exit = [&](const Process_Exit_Status& st) {
            exit_promise.set_value(st);
        };

        std::error_code ec;
        auto child = engine.spawn(opts, std::move(cbs), ec);
        ASSERT_FALSE(ec) << ec.message();

        {
            std::unique_lock<std::mutex> lock(mtx);
            ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() { return ready; }));
        }

        const auto t0 = std::chrono::steady_clock::now();
        child->terminate(std::chrono::milliseconds(3000));

        ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        const auto elapsed = std::chrono::steady_clock::now() - t0;
        const Process_Exit_Status st = exit_future.get();

        EXPECT_TRUE(st.killed_by_engine);
        EXPECT_EQ(st.kind, Process_Exit_Status::Kind::exited);
        EXPECT_EQ(st.exit_code, 0);
        EXPECT_NE(output.find("CAUGHT_TERM"), std::string::npos);
        EXPECT_LT(elapsed, std::chrono::milliseconds(2000));
    }

    // Subcase 2: Leader and grandchild both ignore SIGTERM -> escalates to SIGKILL and kills entire PGID.
    {
        Process_Options opts;
        opts.exe = "/bin/sh";
        opts.args = {
            "-c",
            "trap '' TERM; "
            "(trap '' TERM; exec sleep 60) & "
            "echo $!; "
            "while true; do sleep 1; done"
        };
        opts.enable_stdout = true;
        opts.enable_stderr = false;

        std::mutex mtx;
        std::condition_variable cv;
        std::string output;
        pid_t grandchild_pid = -1;

        std::promise<Process_Exit_Status> exit_promise;
        auto exit_future = exit_promise.get_future();

        Process_Callbacks cbs;
        cbs.on_stdout = [&](std::string_view chunk) {
            std::lock_guard<std::mutex> lock(mtx);
            output.append(chunk);
            const size_t nl = output.find('\n');
            if (nl != std::string::npos && grandchild_pid <= 0) {
                grandchild_pid = static_cast<pid_t>(std::stol(output.substr(0, nl)));
                cv.notify_one();
            }
        };
        cbs.on_exit = [&](const Process_Exit_Status& st) {
            exit_promise.set_value(st);
        };

        std::error_code ec;
        auto child = engine.spawn(opts, std::move(cbs), ec);
        ASSERT_FALSE(ec) << ec.message();

        {
            std::unique_lock<std::mutex> lock(mtx);
            ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() {
                return grandchild_pid > 0;
            }));
        }

        // Give the grandchild a brief moment to install its SIGTERM ignore trap.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        ASSERT_TRUE(is_pid_alive(grandchild_pid));

        // Verify a shorter subsequent grace timeout tightens an existing longer deadline.
        child->terminate(std::chrono::milliseconds(5000));
        child->terminate(std::chrono::milliseconds(200));

        ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        const Process_Exit_Status st = exit_future.get();

        EXPECT_TRUE(st.killed_by_engine);
        EXPECT_EQ(st.kind, Process_Exit_Status::Kind::signaled);
        EXPECT_EQ(st.term_signal, SIGKILL);
        EXPECT_TRUE(wait_pid_gone(child->pid(), std::chrono::seconds(2)));
        EXPECT_TRUE(wait_pid_gone(grandchild_pid, std::chrono::seconds(2)));
    }

    engine.stop();
}

TEST(ProcessEngineTest, LeaderExitsEarlyLeavingOrphanGrandchildAutomaticallyCleaned)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    Process_Options opts;
    opts.exe = "/bin/sh";
    opts.args = {
        "-c",
        "sleep 60 & echo $!; exit 0"
    };
    opts.enable_stdout = true;
    opts.enable_stderr = false;
    opts.graceful_kill_timeout = std::chrono::milliseconds(200);

    std::mutex mtx;
    std::string output;

    std::promise<Process_Exit_Status> exit_promise;
    auto exit_future = exit_promise.get_future();

    Process_Callbacks cbs;
    cbs.on_stdout = [&](std::string_view chunk) {
        std::lock_guard<std::mutex> lock(mtx);
        output.append(chunk);
    };
    cbs.on_exit = [&](const Process_Exit_Status& st) {
        exit_promise.set_value(st);
    };

    std::error_code ec;
    auto child = engine.spawn(opts, std::move(cbs), ec);
    ASSERT_FALSE(ec) << ec.message();

    ASSERT_EQ(exit_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    const Process_Exit_Status st = exit_future.get();
    EXPECT_TRUE(st.ok());
    EXPECT_FALSE(st.killed_by_engine);

    const size_t nl = output.find('\n');
    ASSERT_NE(nl, std::string::npos);
    const pid_t grandchild_pid = static_cast<pid_t>(std::stol(output.substr(0, nl)));
    ASSERT_GT(grandchild_pid, 0);

    EXPECT_TRUE(wait_pid_gone(grandchild_pid, std::chrono::seconds(2)));

    engine.stop();
}

TEST(ProcessEngineTest, ConcurrentPreprocessJobsZeroFdAndZombieLeak)
{
    Process_Engine::Options eng_opts;
    eng_opts.preprocess_threads = 4;

    Process_Engine engine(eng_opts);
    ASSERT_TRUE(engine.start());

    const size_t baseline_fds = count_open_fds();

    static constexpr int job_count = 24;
    std::mutex res_mtx;
    std::condition_variable res_cv;
    int finished = 0;
    int ok_count = 0;
    std::vector<pid_t> spawned_pids;
    spawned_pids.reserve(job_count);

    for (int i = 0; i < job_count; ++i) {
        ASSERT_TRUE(engine.post_preprocess([&, i]() {
            const std::string tag = "job_" + std::to_string(i);
            auto out_buf = std::make_shared<std::string>();

            Process_Options opts;
            opts.exe = "cat";
            opts.enable_stdin = true;
            opts.enable_stdout = true;
            opts.enable_stderr = true;

            Process_Callbacks cbs;
            cbs.on_stdout = [out_buf](std::string_view chunk) {
                out_buf->append(chunk);
            };
            cbs.on_exit = [&, tag, out_buf](const Process_Exit_Status& st) {
                std::lock_guard<std::mutex> lock(res_mtx);
                if (st.ok() && *out_buf == tag)
                    ++ok_count;

                ++finished;
                if (finished == job_count)
                    res_cv.notify_one();
            };

            std::error_code ec;
            auto child = engine.spawn(opts, std::move(cbs), ec);
            if (!child || ec) {
                std::lock_guard<std::mutex> lock(res_mtx);
                ++finished;
                if (finished == job_count)
                    res_cv.notify_one();

                return;
            }

            {
                std::lock_guard<std::mutex> lock(res_mtx);
                spawned_pids.push_back(child->pid());
            }

            EXPECT_TRUE(child->write_stdin(tag));
            child->close_stdin();
        }));
    }

    {
        std::unique_lock<std::mutex> lock(res_mtx);
        ASSERT_TRUE(res_cv.wait_for(lock, std::chrono::seconds(15), [&]() {
            return finished == job_count;
        }));
    }

    EXPECT_EQ(ok_count, job_count);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (engine.active_count() > 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

    EXPECT_EQ(engine.active_count(), 0u);
    EXPECT_EQ(count_open_fds(), baseline_fds);

    for (pid_t pid : spawned_pids)
        EXPECT_FALSE(is_pid_alive(pid)) << "Zombie or stray pid=" << pid;

    engine.stop();
}

TEST(ProcessEngineTest, EngineStopTerminatesAllActiveChildrenAndSupportsRestart)
{
    Process_Engine engine;
    ASSERT_TRUE(engine.start());

    static constexpr int active_jobs = 4;
    std::atomic<int> exit_count {0};
    std::vector<pid_t> pids;

    for (int i = 0; i < active_jobs; ++i) {
        Process_Options opts;
        opts.exe = "/bin/sh";
        opts.args = {"-c", "sleep 60 & wait"};
        opts.enable_stdout = false;
        opts.enable_stderr = false;

        Process_Callbacks cbs;
        cbs.on_exit = [&](const Process_Exit_Status& st) {
            EXPECT_TRUE(st.killed_by_engine);
            exit_count.fetch_add(1, std::memory_order_relaxed);
        };

        std::error_code ec;
        auto child = engine.spawn(opts, std::move(cbs), ec);
        ASSERT_FALSE(ec) << ec.message();
        ASSERT_NE(child, nullptr);
        pids.push_back(child->pid());
    }

    EXPECT_EQ(engine.active_count(), static_cast<size_t>(active_jobs));

    engine.stop(std::chrono::milliseconds(300));

    // All on_exit callbacks must have completed before stop() returns.
    EXPECT_EQ(exit_count.load(std::memory_order_relaxed), active_jobs);
    EXPECT_EQ(engine.active_count(), 0u);
    for (pid_t pid : pids)
        EXPECT_TRUE(wait_pid_gone(pid, std::chrono::seconds(2)));

    // Engine can be restarted cleanly after stop().
    ASSERT_TRUE(engine.start());

    std::promise<Process_Exit_Status> p;
    auto f = p.get_future();

    Process_Options opts;
    opts.exe = "/bin/true";
    opts.enable_stdout = false;
    opts.enable_stderr = false;

    Process_Callbacks cbs;
    cbs.on_exit = [&](const Process_Exit_Status& st) { p.set_value(st); };

    std::error_code ec;
    ASSERT_NE(engine.spawn(opts, std::move(cbs), ec), nullptr);
    ASSERT_EQ(f.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_TRUE(f.get().ok());

    engine.stop();
}
