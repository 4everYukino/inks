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

class Pipe_Writer : public std::enable_shared_from_this<Pipe_Writer>
{
public:
    Pipe_Writer(boost::asio::io_context& ioc, Pipe_Strand strand);
    ~Pipe_Writer();

    Pipe_Writer(const Pipe_Writer&) = delete;
    Pipe_Writer& operator=(const Pipe_Writer&) = delete;

    // Takes ownership of fd only on success.
    bool assign(int fd, std::error_code& ec);

    // Thread-safe, non-blocking async write using reusable double buffers.
    bool write(std::string_view data);

    // Gracefully closes the pipe after all previously buffered bytes are written.
    void close();

    // Must be called on strand_.
    void abort();

private:
    void do_write();
    void on_written(const boost::system::error_code& ec, size_t bytes_written);

private:
    Pipe_Strand strand_;
    boost::asio::posix::stream_descriptor desc_;
    std::vector<char> writing_buf_;
    bool inflight_ = false; // Accessed exclusively on strand_.

    std::mutex mtx_;
    std::vector<char> pending_buf_;
    bool writing_ = false;
    bool close_requested_ = false;
    bool closed_ = false;
};

class Pipe_Reader : public std::enable_shared_from_this<Pipe_Reader>
{
public:
    using Data_Fn = Process_Callbacks::Output_Fn;
    using Eof_Fn = std::function<void()>;

    Pipe_Reader(boost::asio::io_context& ioc,
                Pipe_Strand strand,
                size_t buf_size,
                Data_Fn on_data,
                Eof_Fn on_eof);
    ~Pipe_Reader();

    Pipe_Reader(const Pipe_Reader&) = delete;
    Pipe_Reader& operator=(const Pipe_Reader&) = delete;

    // Takes ownership of fd only on success.
    bool assign(int fd, std::error_code& ec);

    // Must be called on strand_.
    void start();
    bool done() const noexcept;

private:
    void do_read();
    void on_read(const boost::system::error_code& ec, size_t bytes_read);
    void finish();

private:
    Pipe_Strand strand_;
    boost::asio::posix::stream_descriptor desc_;
    size_t buf_size_ = 0;
    std::vector<char> buf_;
    Data_Fn on_data_;
    Eof_Fn on_eof_;
    bool done_ = false;
};

} // namespace: proc

#endif
