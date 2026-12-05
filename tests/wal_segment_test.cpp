#include "wal/wal_record_codec.h"
#include "wal/wal_segment.h"
#include "wal/wal_segment_scanner.h"
#include "wal_test_utils.h"

#include <gtest/gtest.h>

#include <string>
#include <thread>
#include <vector>

using wal::Byte_View;
using wal::Error_Code;
using wal::Mutable_Byte_View;
using wal::Record_Header;
using wal::Record_View;
using wal::Scan_Status;
using wal::WAL_Segment;
using wal::WAL_Segment_Scanner;
using wal::record_header_wire_size;
using wal_test::Temp_Dir;
using wal_test::as_byte_view;

TEST(WALSegmentTest, MoveSemanticsAndIdempotentClose)
{
    Temp_Dir tmp("wal_seg_move_");
    const std::string seg_path = tmp.child("000001.wal");

    WAL_Segment seg1;
    ASSERT_EQ(seg1.open(seg_path, 1, false), Error_Code::ok);
    const int orig_fd = seg1.fd();
    ASSERT_GE(orig_fd, 0);

    const std::string p = "move_payload";
    const Record_View rec{1, 0, as_byte_view(p), {}};
    ASSERT_EQ(seg1.append_batch(&rec, 1), Error_Code::ok);

    WAL_Segment seg2(std::move(seg1));
    EXPECT_EQ(seg1.fd(), -1);
    EXPECT_EQ(seg2.fd(), orig_fd);
    EXPECT_EQ(seg2.id(), 1u);
    EXPECT_EQ(seg2.write_offset(), record_header_wire_size + p.size());

    WAL_Segment seg3;
    seg3 = std::move(seg2);
    EXPECT_EQ(seg2.fd(), -1);
    EXPECT_EQ(seg3.fd(), orig_fd);

    seg3.close();
    seg3.close(); // Idempotent close.
    EXPECT_EQ(seg3.fd(), -1);
}

TEST(WALSegmentTest, AppendBatchExceedingIOVMaxAndConcurrentPread)
{
    Temp_Dir tmp("wal_seg_iov_");
    const std::string seg_path = tmp.child("000001.wal");

    WAL_Segment seg;
    ASSERT_EQ(seg.open(seg_path, 1, false), Error_Code::ok);

    // 1300 non-empty records produce 2600 iovecs (> Linux IOV_MAX = 1024).
    constexpr size_t record_count = 1300;
    std::vector<std::string> payloads;
    std::vector<Record_View> records;
    std::vector<uint64_t> offsets;
    payloads.reserve(record_count);
    records.reserve(record_count);
    offsets.reserve(record_count);

    uint64_t expected_offset = 0;
    for (size_t i = 0; i < record_count; ++i) {
        if (i % 17 == 0)
            payloads.emplace_back(); // Mix in zero-length payloads.
        else
            payloads.push_back("payload_item_" + std::to_string(i));

        offsets.push_back(expected_offset);
        expected_offset += record_header_wire_size + payloads.back().size();

        records.push_back(Record_View{
            static_cast<uint64_t>(i + 1),
            static_cast<uint16_t>(i & 0xFFFFu),
            as_byte_view(payloads.back()),
            {}
        });
    }

    ASSERT_EQ(seg.append_batch(records.data(), records.size()), Error_Code::ok);
    ASSERT_EQ(seg.sync_data(), Error_Code::ok);
    EXPECT_EQ(seg.write_offset(), expected_offset);

    // Concurrent lock-free pread_exact from multiple reader threads.
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&, t]() {
            std::vector<uint8_t> buf;
            for (size_t i = static_cast<size_t>(t); i < record_count; i += 4) {
                const size_t total = record_header_wire_size + payloads[i].size();
                buf.resize(total);
                ASSERT_EQ(
                    seg.pread_exact(offsets[i], Mutable_Byte_View{buf.data(), buf.size()}),
                    Error_Code::ok);

                Record_Header hdr {};
                wal::Record_Codec::decode_header(buf.data(), hdr);
                EXPECT_EQ(hdr.lsn, static_cast<uint64_t>(i + 1));
                EXPECT_EQ(hdr.length, payloads[i].size());
                const Byte_View pv{
                    payloads[i].empty() ? nullptr : buf.data() + record_header_wire_size,
                    payloads[i].size()
                };
                EXPECT_TRUE(wal::Record_Codec::verify_checksum(hdr, pv));
            }
        });
    }
    for (auto& th : readers)
        th.join();

    // Empty batch and empty read succeed; non-zero counts with null pointers fail.
    EXPECT_EQ(seg.append_batch(nullptr, 0), Error_Code::ok);
    EXPECT_EQ(seg.append_batch(nullptr, 1), Error_Code::invalid_arg);
    EXPECT_EQ(seg.pread_exact(0, Mutable_Byte_View{nullptr, 0}), Error_Code::ok);
    EXPECT_EQ(seg.pread_exact(0, Mutable_Byte_View{nullptr, 4}), Error_Code::invalid_arg);

    // Reading past EOF fails cleanly.
    uint8_t tiny[4] = {};
    EXPECT_EQ(
        seg.pread_exact(expected_offset, Mutable_Byte_View{tiny, sizeof(tiny)}),
        Error_Code::io_error);
}

TEST(WALSegmentScannerTest, LargePayloadBypassAndZeroSentinelEOF)
{
    Temp_Dir tmp("wal_scan_large_");
    const std::string seg_path = tmp.child("000001.wal");

    WAL_Segment seg;
    ASSERT_EQ(seg.open(seg_path, 1, false), Error_Code::ok);

    // Payload larger than scanner buffer (4 KB buffer vs 20 KB payload).
    const std::string small_p = "small_record";
    const std::string huge_p(20 * 1024, 'X');
    const Record_View recs[2] = {
        {1, 0, as_byte_view(small_p), {}},
        {2, 0, as_byte_view(huge_p), {}},
    };
    ASSERT_EQ(seg.append_batch(recs, 2), Error_Code::ok);
    const uint64_t valid_end = seg.write_offset();
    seg.close();

    // Append 128 bytes of preallocated zero tail.
    ASSERT_TRUE(wal_test::append_file_bytes(seg_path, std::vector<uint8_t>(128, 0)));

    ASSERT_EQ(seg.open(seg_path, 1, true), Error_Code::ok);
    WAL_Segment_Scanner scanner;
    scanner.reset(&seg, seg.write_offset(), 4096);

    Record_Header hdr {};
    std::vector<uint8_t> payload;

    ASSERT_EQ(scanner.next(1, hdr, payload), Scan_Status::ok);
    EXPECT_EQ(hdr.lsn, 1u);
    EXPECT_EQ(std::string(payload.begin(), payload.end()), small_p);

    ASSERT_EQ(scanner.next(2, hdr, payload), Scan_Status::ok);
    EXPECT_EQ(hdr.lsn, 2u);
    EXPECT_EQ(payload.size(), huge_p.size());
    EXPECT_EQ(std::string(payload.begin(), payload.end()), huge_p);

    EXPECT_EQ(scanner.next(3, hdr, payload), Scan_Status::eof);
    EXPECT_EQ(scanner.last_valid_offset(), valid_end);
}

TEST(WALSegmentScannerTest, DistinguishesTailTruncationFromMidFileCorruption)
{
    Temp_Dir tmp("wal_scan_err_");
    const std::string seg_path = tmp.child("000001.wal");

    WAL_Segment seg;
    ASSERT_EQ(seg.open(seg_path, 1, false), Error_Code::ok);

    const std::string p1 = "record_one";
    const std::string p2 = "record_two";
    const std::string p3 = "record_three";
    const Record_View recs[3] = {
        {1, 0, as_byte_view(p1), {}},
        {2, 0, as_byte_view(p2), {}},
        {3, 0, as_byte_view(p3), {}},
    };
    ASSERT_EQ(seg.append_batch(recs, 3), Error_Code::ok);
    const uint64_t off_after_2 =
        (record_header_wire_size + p1.size()) + (record_header_wire_size + p2.size());
    seg.close();

    std::vector<uint8_t> raw;
    ASSERT_TRUE(wal_test::read_file_bytes(seg_path, raw));

    // Case 1: Flip a byte in the last record's payload -> truncated_tail.
    {
        std::vector<uint8_t> mod = raw;
        mod.back() ^= 0xFFu;
        ASSERT_TRUE(wal_test::write_file_bytes(seg_path, mod));

        WAL_Segment ro;
        ASSERT_EQ(ro.open(seg_path, 1, true), Error_Code::ok);
        WAL_Segment_Scanner scanner;
        scanner.reset(&ro, ro.write_offset());

        Record_Header hdr {};
        std::vector<uint8_t> out;
        EXPECT_EQ(scanner.next(1, hdr, out), Scan_Status::ok);
        EXPECT_EQ(scanner.next(2, hdr, out), Scan_Status::ok);
        EXPECT_EQ(scanner.next(3, hdr, out), Scan_Status::truncated_tail);
        EXPECT_EQ(scanner.last_valid_offset(), off_after_2);
    }

    // Case 2: Flip a byte in the middle (2nd) record's payload -> corrupted_data.
    {
        std::vector<uint8_t> mod = raw;
        const size_t mid_payload_pos =
            (record_header_wire_size + p1.size()) + record_header_wire_size + 2;
        mod[mid_payload_pos] ^= 0x01u;
        ASSERT_TRUE(wal_test::write_file_bytes(seg_path, mod));

        WAL_Segment ro;
        ASSERT_EQ(ro.open(seg_path, 1, true), Error_Code::ok);
        WAL_Segment_Scanner scanner;
        scanner.reset(&ro, ro.write_offset());

        Record_Header hdr {};
        std::vector<uint8_t> out;
        EXPECT_EQ(scanner.next(1, hdr, out), Scan_Status::ok);
        EXPECT_EQ(scanner.next(2, hdr, out), Scan_Status::corrupted_data);
    }

    // Case 3: LSN regression (expected_min_lsn > header.lsn) -> corrupted_data.
    {
        ASSERT_TRUE(wal_test::write_file_bytes(seg_path, raw));

        WAL_Segment ro;
        ASSERT_EQ(ro.open(seg_path, 1, true), Error_Code::ok);
        WAL_Segment_Scanner scanner;
        scanner.reset(&ro, ro.write_offset());

        Record_Header hdr {};
        std::vector<uint8_t> out;
        EXPECT_EQ(scanner.next(10, hdr, out), Scan_Status::corrupted_data);
    }
}
