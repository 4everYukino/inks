#include "wal/wal_core.h"
#include "wal_test_utils.h"

#include <gtest/gtest.h>

#include <limits>
#include <string>
#include <vector>

using wal::Byte_View;
using wal::Error_Code;
using wal::Mutable_Byte_View;
using wal::Record_Location;
using wal::Record_View;
using wal::WAL_Core;
using wal::WAL_Options;
using wal::record_header_wire_size;
using wal_test::Temp_Dir;
using wal_test::as_byte_view;
using wal_test::to_string;

TEST(WALCoreTest, SingleThreadBatchAppendReopenAndReplay)
{
    Temp_Dir tmp("wal_core_basic_");
    WAL_Options opts;
    opts.dir = tmp.path();

    WAL_Core wal;
    ASSERT_EQ(wal.open(opts), Error_Code::ok);
    ASSERT_TRUE(wal.is_open());

    // Empty batch with null payloads is allowed; non-zero count with null payloads is rejected.
    uint64_t empty_lsn = 0;
    EXPECT_EQ(wal.append_batch(nullptr, 0, false, &empty_lsn), Error_Code::ok);
    EXPECT_EQ(empty_lsn, 1u);
    EXPECT_EQ(wal.append_batch(nullptr, 1, false, &empty_lsn), Error_Code::invalid_arg);

    const Byte_View bad_payload{nullptr, 4};
    EXPECT_EQ(wal.append_batch(&bad_payload, 1, false, &empty_lsn), Error_Code::invalid_arg);

    std::vector<std::string> expected;
    for (int batch = 0; batch < 5; ++batch) {
        std::vector<std::string> batch_str;
        std::vector<Byte_View> views;
        for (int i = 0; i < 10; ++i) {
            batch_str.push_back("b" + std::to_string(batch) + "_item_" + std::to_string(i));
            expected.push_back(batch_str.back());
        }
        for (const auto& s : batch_str)
            views.push_back(as_byte_view(s));

        uint64_t first_lsn = 0;
        ASSERT_EQ(wal.append_batch(views.data(), views.size(), true, &first_lsn), Error_Code::ok);
        EXPECT_EQ(first_lsn, static_cast<uint64_t>(batch * 10 + 1));
        EXPECT_EQ(wal.committed_lsn(), static_cast<uint64_t>((batch + 1) * 10));
    }

    wal.close();
    EXPECT_FALSE(wal.is_open());

    // Reopen and replay everything.
    WAL_Core reopened;
    ASSERT_EQ(reopened.open(opts), Error_Code::ok);

    std::vector<std::string> replayed;
    uint64_t prev_lsn = 0;
    ASSERT_EQ(reopened.replay([&](const Record_View& rec) {
        EXPECT_EQ(rec.lsn, prev_lsn + 1);
        prev_lsn = rec.lsn;
        replayed.push_back(to_string(rec.payload));
        return true;
    }), Error_Code::ok);

    EXPECT_EQ(replayed, expected);
    EXPECT_EQ(reopened.committed_lsn(), expected.size());

    // Verify early stop from visitor works cleanly without regressing committed_lsn or next_lsn.
    size_t seen = 0;
    ASSERT_EQ(reopened.replay([&](const Record_View&) {
        ++seen;
        return seen < 7;
    }), Error_Code::ok);
    EXPECT_EQ(seen, 7u);
    EXPECT_EQ(reopened.committed_lsn(), expected.size());

    const std::string after_early = "after_early_stop";
    const Byte_View after_v = as_byte_view(after_early);
    uint64_t next_lsn = 0;
    ASSERT_EQ(reopened.append_batch(&after_v, 1, true, &next_lsn), Error_Code::ok);
    EXPECT_EQ(next_lsn, expected.size() + 1);
}

TEST(WALCoreTest, RotationReadAtVerificationAndPurgeSegments)
{
    Temp_Dir tmp("wal_core_rotate_");
    WAL_Options opts;
    opts.dir = tmp.path();
    opts.max_segment_bytes = 128; // Small cap to force frequent rotations.
    opts.sync_on_rotate = true;

    WAL_Core wal;
    ASSERT_EQ(wal.open(opts), Error_Code::ok);

    // Write a single batch that spans multiple segments + an oversized record.
    std::vector<std::string> payloads;
    for (int i = 0; i < 20; ++i)
        payloads.push_back("seg_payload_" + std::to_string(i) + "_padding_data");
    payloads.push_back(std::string(300, 'Z')); // Single record > max_segment_bytes.

    std::vector<Byte_View> views;
    views.reserve(payloads.size());
    for (const auto& s : payloads)
        views.push_back(as_byte_view(s));

    uint64_t first_lsn = 0;
    ASSERT_EQ(wal.append_batch(views.data(), views.size(), true, &first_lsn), Error_Code::ok);
    EXPECT_EQ(first_lsn, 1u);
    wal.close();

    // Reopen and collect Record_Location for every record via replay.
    ASSERT_EQ(wal.open(opts), Error_Code::ok);
    std::vector<Record_Location> locs;
    std::vector<std::string> replayed;
    ASSERT_EQ(wal.replay([&](const Record_View& rec) {
        locs.push_back(rec.location);
        replayed.push_back(to_string(rec.payload));
        return true;
    }), Error_Code::ok);

    ASSERT_EQ(replayed, payloads);
    ASSERT_GT(locs.back().segment_id, 3u); // Multiple segments created.

    // Random point reads across all segments.
    std::vector<uint8_t> buf;
    for (size_t i = 0; i < locs.size(); ++i) {
        buf.resize(locs[i].length);
        ASSERT_EQ(
            wal.read_at(locs[i], Mutable_Byte_View{buf.data(), buf.size()}),
            Error_Code::ok);
        EXPECT_EQ(std::string(buf.begin(), buf.end()), payloads[i]);
    }

    // Buffer too small or overflowing offset -> invalid_arg.
    uint8_t tiny[2] = {};
    EXPECT_EQ(wal.read_at(locs[0], Mutable_Byte_View{tiny, sizeof(tiny)}), Error_Code::invalid_arg);

    Record_Location overflow_loc = locs[0];
    overflow_loc.offset = std::numeric_limits<uint64_t>::max();
    buf.resize(overflow_loc.length);
    EXPECT_EQ(wal.read_at(overflow_loc, Mutable_Byte_View{buf.data(), buf.size()}), Error_Code::invalid_arg);

    // Purge segments strictly before segment 3.
    ASSERT_EQ(wal.purge_segments_before(3), Error_Code::ok);
    EXPECT_FALSE(wal_test::file_exists(tmp.child("000001.wal")));
    EXPECT_FALSE(wal_test::file_exists(tmp.child("000002.wal")));
    EXPECT_TRUE(wal_test::file_exists(tmp.child("000003.wal")));

    // Reading from purged segment fails cleanly with invalid_arg.
    buf.resize(locs[0].length);
    EXPECT_EQ(wal.read_at(locs[0], Mutable_Byte_View{buf.data(), buf.size()}), Error_Code::invalid_arg);

    // Purging beyond the active segment must never delete the active segment.
    const uint64_t active_id = locs.back().segment_id;
    ASSERT_EQ(wal.purge_segments_before(active_id + 10), Error_Code::ok);
    buf.resize(locs.back().length);
    ASSERT_EQ(wal.read_at(locs.back(), Mutable_Byte_View{buf.data(), buf.size()}), Error_Code::ok);
    EXPECT_EQ(std::string(buf.begin(), buf.end()), payloads.back());

    // Corrupting a byte on disk causes read_at to detect checksum failure.
    char seg_name[32];
    std::snprintf(seg_name, sizeof(seg_name), "%06llu.wal", static_cast<unsigned long long>(active_id));
    const std::string active_path = tmp.child(seg_name);
    std::vector<uint8_t> raw;
    ASSERT_TRUE(wal_test::read_file_bytes(active_path, raw));
    raw[locs.back().offset + record_header_wire_size + 10] ^= 0x55u;
    ASSERT_TRUE(wal_test::write_file_bytes(active_path, raw));

    EXPECT_EQ(wal.read_at(locs.back(), Mutable_Byte_View{buf.data(), buf.size()}), Error_Code::corrupted);
}

TEST(WALCoreTest, CrashRecoveryTruncatesTornTailAndAllowsContinuedAppends)
{
    enum class Tail_Corruption {
        half_header,
        half_payload,
        corrupt_last_payload,
        zero_sentinel_tail,
    };

    const Tail_Corruption cases[] = {
        Tail_Corruption::half_header,
        Tail_Corruption::half_payload,
        Tail_Corruption::corrupt_last_payload,
        Tail_Corruption::zero_sentinel_tail,
    };

    for (Tail_Corruption mode : cases) {
        Temp_Dir tmp("wal_core_crash_");
        WAL_Options opts;
        opts.dir = tmp.path();

        WAL_Core wal;
        ASSERT_EQ(wal.open(opts), Error_Code::ok);

        const std::string r1 = "valid_record_1";
        const std::string r2 = "valid_record_2";
        const std::string r3 = "victim_record_3_long_payload";
        const Byte_View initial[2] = {as_byte_view(r1), as_byte_view(r2)};
        ASSERT_EQ(wal.append_batch(initial, 2, true, nullptr), Error_Code::ok);

        const std::string seg_path = tmp.child("000001.wal");
        const uint64_t valid_size = wal_test::file_size(seg_path);

        if (mode == Tail_Corruption::half_header) {
            wal.close();
            ASSERT_TRUE(wal_test::append_file_bytes(seg_path, std::vector<uint8_t>(11, 0xAB)));
        } else if (mode == Tail_Corruption::half_payload) {
            const Byte_View third = as_byte_view(r3);
            ASSERT_EQ(wal.append_batch(&third, 1, true, nullptr), Error_Code::ok);
            wal.close();
            std::vector<uint8_t> raw;
            ASSERT_TRUE(wal_test::read_file_bytes(seg_path, raw));
            raw.resize(raw.size() - 10); // Cut off last 10 bytes of r3's payload.
            ASSERT_TRUE(wal_test::write_file_bytes(seg_path, raw));
        } else if (mode == Tail_Corruption::corrupt_last_payload) {
            const Byte_View third = as_byte_view(r3);
            ASSERT_EQ(wal.append_batch(&third, 1, true, nullptr), Error_Code::ok);
            wal.close();
            std::vector<uint8_t> raw;
            ASSERT_TRUE(wal_test::read_file_bytes(seg_path, raw));
            raw.back() ^= 0x7Fu; // Flip last byte of r3 right at EOF.
            ASSERT_TRUE(wal_test::write_file_bytes(seg_path, raw));
        } else {
            wal.close();
            ASSERT_TRUE(wal_test::append_file_bytes(seg_path, std::vector<uint8_t>(64, 0x00)));
        }

        // Reopen and replay -> must cleanly recover r1, r2 and truncate to valid_size.
        WAL_Core recovered;
        ASSERT_EQ(recovered.open(opts), Error_Code::ok);
        std::vector<std::string> got;
        ASSERT_EQ(recovered.replay([&](const Record_View& rec) {
            got.push_back(to_string(rec.payload));
            return true;
        }), Error_Code::ok);

        ASSERT_EQ(got.size(), 2u);
        EXPECT_EQ(got[0], r1);
        EXPECT_EQ(got[1], r2);
        EXPECT_EQ(recovered.committed_lsn(), 2u);
        EXPECT_EQ(wal_test::file_size(seg_path), valid_size);

        // Appending after recovery must allocate LSN 3 and replay cleanly.
        const std::string r_after = "post_recovery_record";
        const Byte_View after_v = as_byte_view(r_after);
        uint64_t next_lsn = 0;
        ASSERT_EQ(recovered.append_batch(&after_v, 1, true, &next_lsn), Error_Code::ok);
        EXPECT_EQ(next_lsn, 3u);
        recovered.close();

        WAL_Core verify;
        ASSERT_EQ(verify.open(opts), Error_Code::ok);
        got.clear();
        ASSERT_EQ(verify.replay([&](const Record_View& rec) {
            got.push_back(to_string(rec.payload));
            return true;
        }), Error_Code::ok);
        ASSERT_EQ(got.size(), 3u);
        EXPECT_EQ(got[2], r_after);
    }
}

TEST(WALCoreTest, MidFileCorruptionAndOldSegmentTruncationFailWithoutSilentTruncate)
{
    // Part A: Mid-file byte flip must fail replay and must NOT truncate the file.
    {
        Temp_Dir tmp("wal_core_midcorrupt_");
        WAL_Options opts;
        opts.dir = tmp.path();

        WAL_Core wal;
        ASSERT_EQ(wal.open(opts), Error_Code::ok);
        const std::string r1 = "rec_1";
        const std::string r2 = "rec_2_middle";
        const std::string r3 = "rec_3_after_middle";
        const Byte_View views[3] = {as_byte_view(r1), as_byte_view(r2), as_byte_view(r3)};
        ASSERT_EQ(wal.append_batch(views, 3, true, nullptr), Error_Code::ok);
        wal.close();

        const std::string seg_path = tmp.child("000001.wal");
        std::vector<uint8_t> raw;
        ASSERT_TRUE(wal_test::read_file_bytes(seg_path, raw));
        const size_t orig_size = raw.size();

        const size_t mid_byte = (record_header_wire_size + r1.size()) + record_header_wire_size + 1;
        raw[mid_byte] ^= 0x04u;
        ASSERT_TRUE(wal_test::write_file_bytes(seg_path, raw));

        WAL_Core reopened;
        ASSERT_EQ(reopened.open(opts), Error_Code::ok);
        EXPECT_EQ(reopened.replay([](const Record_View&) { return true; }), Error_Code::corrupted);
        EXPECT_EQ(wal_test::file_size(seg_path), orig_size);
    }

    // Part B: Truncation in an older (non-active) segment must fail replay.
    {
        Temp_Dir tmp("wal_core_oldtrunc_");
        WAL_Options opts;
        opts.dir = tmp.path();
        opts.max_segment_bytes = 64;

        WAL_Core wal;
        ASSERT_EQ(wal.open(opts), Error_Code::ok);
        const std::string p1 = "seg1_record_1_payload_data";
        const std::string p2 = "seg2_record_2_payload_data";
        const Byte_View views[2] = {as_byte_view(p1), as_byte_view(p2)};
        ASSERT_EQ(wal.append_batch(views, 2, true, nullptr), Error_Code::ok);
        wal.close();

        ASSERT_TRUE(wal_test::file_exists(tmp.child("000001.wal")));
        ASSERT_TRUE(wal_test::file_exists(tmp.child("000002.wal")));

        // Append torn tail bytes to historical segment 1.
        ASSERT_TRUE(wal_test::append_file_bytes(
            tmp.child("000001.wal"), std::vector<uint8_t>(7, 0xEE)));

        WAL_Core reopened;
        ASSERT_EQ(reopened.open(opts), Error_Code::ok);
        EXPECT_EQ(reopened.replay([](const Record_View&) { return true; }), Error_Code::corrupted);
    }
}

TEST(WALCoreTest, SnapshotFingerprintValidationViaWalMeta)
{
    Temp_Dir tmp("wal_core_fp_");
    WAL_Options opts;
    opts.dir = tmp.path();
    opts.max_segment_bytes = 64;
    opts.snapshot_fingerprint = "sha256:9f86d081884c7d659a2feaa0c55ad015";

    WAL_Core wal;
    ASSERT_EQ(wal.open(opts), Error_Code::ok);
    EXPECT_TRUE(wal_test::file_exists(tmp.child("wal.meta")));

    const std::string p1 = "assertion_1_proved_payload_padding";
    const std::string p2 = "assertion_2_cex_payload_padding";
    const Byte_View views[2] = {as_byte_view(p1), as_byte_view(p2)};
    ASSERT_EQ(wal.append_batch(views, 2, true, nullptr), Error_Code::ok);

    // Purge segment 1; wal.meta must preserve fingerprint independently of segments.
    ASSERT_EQ(wal.purge_segments_before(2), Error_Code::ok);
    wal.close();

    // Matching fingerprint opens and replays cleanly.
    ASSERT_EQ(wal.open(opts), Error_Code::ok);
    std::vector<std::string> replayed;
    ASSERT_EQ(wal.replay([&](const Record_View& rec) {
        replayed.push_back(to_string(rec.payload));
        return true;
    }), Error_Code::ok);
    ASSERT_EQ(replayed.size(), 1u);
    EXPECT_EQ(replayed[0], p2);
    wal.close();

    // Mismatched fingerprint is rejected at open() time.
    WAL_Options wrong_opts = opts;
    wrong_opts.snapshot_fingerprint = "sha256:different_design_snapshot";
    EXPECT_EQ(wal.open(wrong_opts), Error_Code::fingerprint_mismatch);

    // Corrupted wal.meta is rejected with Error_Code::corrupted.
    std::vector<uint8_t> meta_raw;
    ASSERT_TRUE(wal_test::read_file_bytes(tmp.child("wal.meta"), meta_raw));
    meta_raw.back() ^= 0xFFu;
    ASSERT_TRUE(wal_test::write_file_bytes(tmp.child("wal.meta"), meta_raw));
    EXPECT_EQ(wal.open(opts), Error_Code::corrupted);

    // Existing un-fingerprinted WAL opened with a non-empty fingerprint fails with mismatch.
    Temp_Dir legacy_tmp("wal_core_legacy_");
    WAL_Options legacy_opts;
    legacy_opts.dir = legacy_tmp.path();
    ASSERT_EQ(wal.open(legacy_opts), Error_Code::ok);
    wal.close();

    legacy_opts.snapshot_fingerprint = "sha256:newly_required";
    EXPECT_EQ(wal.open(legacy_opts), Error_Code::fingerprint_mismatch);
}
