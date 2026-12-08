#include "wal/wal_group_commit.h"
#include "wal_test_utils.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using wal::Byte_View;
using wal::Error_Code;
using wal::Group_Commit_Config;
using wal::Mutable_Byte_View;
using wal::Record_Location;
using wal::Record_View;
using wal::WAL_Group_Commit;
using wal_test::Temp_Dir;
using wal_test::as_byte_view;
using wal_test::to_string;

TEST(WALGroupCommitTest, MultiThreadedConcurrentAppendsUniqueContiguousLSNAndDurability)
{
    Temp_Dir tmp("wal_gc_mt_");
    Group_Commit_Config cfg;
    cfg.core_options.dir = tmp.path();
    cfg.core_options.max_segment_bytes = 4096;
    cfg.core_options.snapshot_fingerprint = "design_v1_fp";
    cfg.max_batch_items = 64;
    cfg.flush_interval_ms = 0;

    WAL_Group_Commit gc;
    ASSERT_EQ(gc.open(cfg), Error_Code::ok);
    EXPECT_EQ(gc.append_sync(Byte_View{nullptr, 4}, nullptr), Error_Code::invalid_arg);

    constexpr int num_threads = 8;
    constexpr int per_thread = 100;
    constexpr size_t total_records = num_threads * per_thread;

    std::mutex map_mtx;
    std::map<uint64_t, std::string> committed;

    std::vector<std::thread> producers;
    producers.reserve(num_threads);
    for (int t = 0; t < num_threads; ++t) {
        producers.emplace_back([&, t]() {
            for (int i = 0; i < per_thread; ++i) {
                const std::string payload =
                    "t" + std::to_string(t) + "_seq_" + std::to_string(i);
                uint64_t lsn = 0;
                const Error_Code err = gc.append_sync(as_byte_view(payload), &lsn);
                ASSERT_EQ(err, Error_Code::ok);
                ASSERT_GT(lsn, 0u);

                std::lock_guard<std::mutex> g(map_mtx);
                EXPECT_TRUE(committed.emplace(lsn, payload).second)
                    << "Duplicate LSN detected: " << lsn;
            }
        });
    }

    for (auto& th : producers)
        th.join();

    EXPECT_EQ(committed.size(), total_records);
    EXPECT_EQ(gc.committed_lsn(), total_records);
    gc.close();

    // Reopen and replay to verify strict contiguity and payload integrity.
    WAL_Group_Commit reopened;
    ASSERT_EQ(reopened.open(cfg), Error_Code::ok);

    size_t replayed_cnt = 0;
    ASSERT_EQ(reopened.replay([&](const Record_View& rec) {
        ++replayed_cnt;
        EXPECT_EQ(rec.lsn, static_cast<uint64_t>(replayed_cnt));
        const auto it = committed.find(rec.lsn);
        EXPECT_NE(it, committed.end());
        if (it != committed.end()) {
            EXPECT_EQ(to_string(rec.payload), it->second);
        }

        return true;
    }), Error_Code::ok);

    EXPECT_EQ(replayed_cnt, total_records);

    // Appending after replay must resume at total_records + 1.
    const std::string extra = "after_reopen";
    uint64_t extra_lsn = 0;
    ASSERT_EQ(reopened.append_sync(as_byte_view(extra), &extra_lsn), Error_Code::ok);
    EXPECT_EQ(extra_lsn, total_records + 1);

    // Calling replay() after writes started must fail cleanly.
    EXPECT_EQ(reopened.replay([](const Record_View&) { return true; }), Error_Code::invalid_arg);
}

TEST(WALGroupCommitTest, LingerWindowCoalescesAndFlushesEarlyAtThreshold)
{
    // Part A: Coalesced writes with a short linger window survive restart.
    {
        Temp_Dir tmp("wal_gc_linger_");
        Group_Commit_Config cfg;
        cfg.core_options.dir = tmp.path();
        cfg.max_batch_items = 128;
        cfg.flush_interval_ms = 8;

        WAL_Group_Commit gc;
        ASSERT_EQ(gc.open(cfg), Error_Code::ok);

        constexpr int num_threads = 6;
        constexpr int per_thread = 15;
        std::vector<std::thread> threads;
        std::atomic<size_t> ok_count {0};

        for (int t = 0; t < num_threads; ++t) {
            threads.emplace_back([&, t]() {
                for (int i = 0; i < per_thread; ++i) {
                    const std::string p = "linger_" + std::to_string(t) + "_" + std::to_string(i);
                    uint64_t lsn = 0;
                    if (gc.append_sync(as_byte_view(p), &lsn) == Error_Code::ok)
                        ok_count.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& th : threads)
            th.join();

        EXPECT_EQ(ok_count.load(), static_cast<size_t>(num_threads * per_thread));
        gc.close();

        WAL_Group_Commit verify;
        ASSERT_EQ(verify.open(cfg), Error_Code::ok);
        size_t seen = 0;
        ASSERT_EQ(verify.replay([&](const Record_View&) {
            ++seen;
            return true;
        }), Error_Code::ok);
        EXPECT_EQ(seen, static_cast<size_t>(num_threads * per_thread));
    }

    // Part B: Reaching max_batch_items triggers immediate flush without waiting for linger timeout.
    {
        Temp_Dir tmp("wal_gc_early_flush_");
        Group_Commit_Config cfg;
        cfg.core_options.dir = tmp.path();
        cfg.max_batch_items = 4;
        cfg.flush_interval_ms = 5000; // Very long linger window.

        WAL_Group_Commit gc;
        ASSERT_EQ(gc.open(cfg), Error_Code::ok);

        const auto start = std::chrono::steady_clock::now();
        std::vector<std::thread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&, t]() {
                const std::string p = "early_" + std::to_string(t);
                uint64_t lsn = 0;
                EXPECT_EQ(gc.append_sync(as_byte_view(p), &lsn), Error_Code::ok);
            });
        }
        for (auto& th : threads)
            th.join();
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count();

        EXPECT_LT(elapsed_ms, 2000);
    }
}

TEST(WALGroupCommitTest, ConcurrentReadAtDuringRotationAndGracefulClose)
{
    Temp_Dir tmp("wal_gc_rw_");
    Group_Commit_Config cfg;
    cfg.core_options.dir = tmp.path();
    cfg.core_options.max_segment_bytes = 512;
    cfg.max_batch_items = 32;

    // Seed initial records and capture their locations via replay.
    std::vector<Record_Location> seed_locs;
    std::vector<std::string> seed_payloads;
    {
        WAL_Group_Commit seed;
        ASSERT_EQ(seed.open(cfg), Error_Code::ok);
        for (int i = 0; i < 20; ++i) {
            const std::string p = "seed_record_" + std::to_string(i) + "_content";
            seed_payloads.push_back(p);
            ASSERT_EQ(seed.append_sync(as_byte_view(p), nullptr), Error_Code::ok);
        }
        seed.close();
    }

    WAL_Group_Commit gc;
    ASSERT_EQ(gc.open(cfg), Error_Code::ok);
    EXPECT_EQ(gc.append_sync(Byte_View{nullptr, 4}, nullptr), Error_Code::invalid_arg);
    ASSERT_EQ(gc.replay([&](const Record_View& rec) {
        seed_locs.push_back(rec.location);
        return true;
    }), Error_Code::ok);
    ASSERT_EQ(seed_locs.size(), seed_payloads.size());

    // Run concurrent readers (read_at) while writers trigger frequent segment rotations,
    // and then invoke close() mid-flight to verify graceful drain and zero races.
    std::atomic<bool> stop_readers {false};
    std::mutex ack_mtx;
    std::map<uint64_t, std::string> acked_writes;

    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r]() {
            std::vector<uint8_t> buf;
            size_t iter = 0;
            while (!stop_readers.load(std::memory_order_acquire)) {
                const size_t idx = (iter + static_cast<size_t>(r)) % seed_locs.size();
                buf.resize(seed_locs[idx].length);
                const Error_Code err =
                    gc.read_at(seed_locs[idx], Mutable_Byte_View{buf.data(), buf.size()});
                if (err == Error_Code::not_open)
                    break;

                ASSERT_EQ(err, Error_Code::ok);
                EXPECT_EQ(std::string(buf.begin(), buf.end()), seed_payloads[idx]);
                ++iter;
            }
        });
    }

    std::vector<std::thread> writers;
    for (int w = 0; w < 4; ++w) {
        writers.emplace_back([&, w]() {
            for (int i = 0; i < 80; ++i) {
                const std::string p = "w" + std::to_string(w) + "_rec_" + std::to_string(i);
                uint64_t lsn = 0;
                const Error_Code err = gc.append_sync(as_byte_view(p), &lsn);
                if (err == Error_Code::closed)
                    break;

                ASSERT_EQ(err, Error_Code::ok);
                std::lock_guard<std::mutex> g(ack_mtx);
                EXPECT_TRUE(acked_writes.emplace(lsn, p).second);
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    gc.close();
    stop_readers.store(true, std::memory_order_release);

    for (auto& th : writers)
        th.join();
    for (auto& th : readers)
        th.join();

    // Subsequent writes after close must return closed.
    const std::string late = "after_close";
    EXPECT_EQ(gc.append_sync(as_byte_view(late), nullptr), Error_Code::closed);

    // Every acknowledged write MUST be present on disk after restart.
    WAL_Group_Commit verify;
    ASSERT_EQ(verify.open(cfg), Error_Code::ok);
    std::map<uint64_t, std::string> disk_records;
    ASSERT_EQ(verify.replay([&](const Record_View& rec) {
        disk_records.emplace(rec.lsn, to_string(rec.payload));
        return true;
    }), Error_Code::ok);

    for (const auto& kv : acked_writes) {
        const auto it = disk_records.find(kv.first);
        ASSERT_NE(it, disk_records.end()) << "Acknowledged LSN missing: " << kv.first;
        EXPECT_EQ(it->second, kv.second);
    }
}
