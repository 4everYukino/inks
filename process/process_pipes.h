#ifndef PROCESS_PIPES_H
#define PROCESS_PIPES_H

#include "process_options.h"

#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <string_view>
#include <system_error>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/posix/stream_descriptor.hpp>
#include <boost/asio/strand.hpp>

namespace proc {

using Pipe_Strand = boost::asio::strand<boost::asio::io_context::executor_type>;

class Async_Pipe_Writer : public std::enable_shared_from_this<Async_Pipe_Writer>
{
public:
    Async_Pipe_Writer(boost::asio::io_context& ioc, Pipe_Strand strand);
    ~Async_Pipe_Writer();

    Async_Pipe_Writer(const Async_Pipe_Writer&) = delete;
    Async_Pipe_Writer& operator=(const Async_Pipe_Writer&) = delete;

    // Takes ownership of fd only on success.
    bool assign(int fd, std::error_code& ec);

    // Thread-safe, non-blocking async write using reusable double buffers.
    bool write(std::string_view data);

    // Gracefully closes the pipe after all previously buffered bytes are written.
    void close();

    // Must be called on strand_.
    void abort_on_strand();

private:
    void do_write();
    void on_written(const boost::system::error_code& ec, size_t bytes_written);

private:
    Pipe_Strand strand_;
    boost::asio::posix::stream_descriptor desc_;
    std::vector<char> writing_buf_;

    std::mutex mtx_;
    std::vector<char> pending_buf_;
    bool inflight_ = false;
    bool writing_ = false;
    bool close_requested_ = false;
    bool closed_ = false;
};

class Async_Pipe_Reader : public std::enable_shared_from_this<Async_Pipe_Reader>
{
public:
    using Data_Callback = Process_Callbacks::Output_Callback;
    using Eof_Callback = std::function<void()>;

    Async_Pipe_Reader(boost::asio::io_context& ioc,
                      Pipe_Strand strand,
                      size_t chunk_size,
                      Data_Callback on_data,
                      Eof_Callback on_eof);
    ~Async_Pipe_Reader();

    Async_Pipe_Reader(const Async_Pipe_Reader&) = delete;
    Async_Pipe_Reader& operator=(const Async_Pipe_Reader&) = delete;

    // Takes ownership of fd only on success.
    bool assign(int fd, std::error_code& ec);

    // Must be called on strand_.
    void start_on_strand();
    void close_on_strand();
    bool is_done() const noexcept;

private:
    void start_read();
    void on_read(const boost::system::error_code& ec, size_t bytes_read);

private:
    Pipe_Strand strand_;
    boost::asio::posix::stream_descriptor desc_;
    size_t chunk_size_ = 0;
    std::vector<char> buf_;
    Data_Callback on_data_;
    Eof_Callback on_eof_;
    bool done_ = false;
};

} // namespace: proc

#endif
