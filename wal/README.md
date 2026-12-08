```
+---------------------------------------------------------------------------------------------+
|                                        WAL Call Flow                                        |
+---------------------------------------------------------------------------------------------+

[1. Open & Close]
  Caller
    |-- WAL_Group_Commit::open()
    |     |-- WAL_Core::open()
    |     |     |-- Record_Codec::crc32c_extend()
    |     |     +-- WAL_Segment::open()
    |     +-- MPSC_Batch_Queue::reset()
    |
    +-- WAL_Group_Commit::close()
          |-- MPSC_Batch_Queue::close()
          +-- WAL_Core::close()
                +-- WAL_Segment::close()

[2. Recovery / Replay]
  Caller
    +-- WAL_Group_Commit::replay()
          +-- WAL_Core::replay()
                |-- WAL_Segment_Scanner::reset()
                |-- WAL_Segment_Scanner::next()
                |     |-- WAL_Segment::pread_exact()
                |     |-- Record_Codec::decode_header()
                |     |-- Record_Codec::is_zero_header()
                |     +-- Record_Codec::verify_checksum()
                |           +-- Record_Codec::compute_crc32c()
                |                 +-- Record_Codec::crc32c_extend()
                |-- WAL_Segment_Scanner::last_valid_offset()
                +-- WAL_Segment::truncate() -> WAL_Segment::sync_data()

[3. Group Commit Write Path]
  Producer Threads
    +-- WAL_Group_Commit::append_sync()
          |-- MPSC_Batch_Queue::push()
          +-- Write_Request::wait()
                    |
                    v
          MPSC_Batch_Queue::drain() / MPSC_Batch_Queue::drain_until()
            |-- WAL_Core::append_batch()
            |     |-- WAL_Segment::sync_data() -> WAL_Segment::open()
            |     +-- WAL_Segment::append_batch()
            |           |-- Record_Codec::make_header()
            |           |     +-- Record_Codec::compute_crc32c()
            |           |           +-- Record_Codec::crc32c_extend()
            |           +-- Record_Codec::encode_header()
            |-- WAL_Core::sync_active_segment()
            |     +-- WAL_Segment::sync_data()
            +-- Write_Request::notify()

[4. Point Read Path]
  Reader Threads
    +-- WAL_Group_Commit::read_at()
          +-- WAL_Core::read_at()
                |-- WAL_Segment::pread_exact()
                |-- Record_Codec::decode_header()
                +-- Record_Codec::verify_checksum()
                      +-- Record_Codec::compute_crc32c()
                            +-- Record_Codec::crc32c_extend()

[5. Segment Purge & Watermark]
  Caller
    |-- WAL_Group_Commit::purge_segments_before()
    |     +-- WAL_Core::purge_segments_before()
    |           +-- WAL_Segment::close()
    +-- WAL_Group_Commit::committed_lsn()
          +-- WAL_Core::committed_lsn()
```
