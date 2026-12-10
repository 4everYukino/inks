#include "process_pipes.h"

#include <utility>

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/buffer.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/write.hpp>

namespace asio = boost::asio;

namespace proc {

static bool assign_descriptor(asio::posix::stream_descriptor& desc,
                              int fd,
                              std::error_code& ec)
{
    boost::system::error_code assign_ec;
    desc.assign(fd, assign_ec);
    if (assign_ec) {
        ec = std::error_code(assign_ec.value(), std::system_category());
        return false;
    }

    return true;
}

Async_Pipe_Writer::Async_Pipe_Writer(asio::io_context& ioc, Pipe_Strand strand)
    : strand_(std::move(strand)),
      desc_(ioc)
{
}

Async_Pipe_Writer::~Async_Pipe_Writer()
{
    boost::system::error_code ignored;
    if (desc_.is_open())
        desc_.close(ignored);
}

bool Async_Pipe_Writer::assign(int fd, std::error_code& ec)
{
    return assign_descriptor(desc_, fd, ec);
}

bool Async_Pipe_Writer::write(std::string_view data)
{
    if (data.empty()) {
        std::lock_guard<std::mutex> lock(mtx_);
        return !closed_ && !close_requested_;
    }

    bool need_kick = false;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (closed_ || close_requested_)
            return false;

        pending_buf_.insert(pending_buf_.end(), data.data(), data.data() + data.size());

        if (!writing_) {
            writing_ = true;
            need_kick = true;
        }
    }

    if (need_kick) {
        asio::post(strand_, [self = shared_from_this()]() {
            self->do_write();
        });
    }

    return true;
}

void Async_Pipe_Writer::close()
{
    bool need_kick = false;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (closed_ || close_requested_)
            return;

        close_requested_ = true;

        if (!writing_) {
            writing_ = true;
            need_kick = true;
        }
    }

    if (need_kick) {
        asio::post(strand_, [self = shared_from_this()]() {
            self->do_write();
        });
    }
}

void Async_Pipe_Writer::abort_on_strand()
{
    bool release_writing_buf = false;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        closed_ = true;
        writing_ = false;
        pending_buf_.clear();
        pending_buf_.shrink_to_fit();

        // Only shrink writing_buf_ when no async_write currently references it.
        release_writing_buf = !inflight_;
    }

    if (release_writing_buf) {
        writing_buf_.clear();
        writing_buf_.shrink_to_fit();
    }

    boost::system::error_code ignored;
    if (desc_.is_open())
        desc_.close(ignored);
}

void Async_Pipe_Writer::do_write()
{
    bool should_close = false;
    bool has_data = false;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (inflight_)
            return;

        if (closed_ || !desc_.is_open()) {
            closed_ = true;
            writing_ = false;
            pending_buf_.clear();
            pending_buf_.shrink_to_fit();
            writing_buf_.clear();
            writing_buf_.shrink_to_fit();
            return;
        }

        if (pending_buf_.empty()) {
            writing_ = false;

            if (close_requested_) {
                closed_ = true;
                should_close = true;
                pending_buf_.shrink_to_fit();
                writing_buf_.clear();
                writing_buf_.shrink_to_fit();
            }
        } else {
            // O(1) double-buffer swap: reuses capacity across writes without reallocations.
            // writing_buf_ stays exclusively owned by strand_ until async_write finishes.
            writing_buf_.clear();
            writing_buf_.swap(pending_buf_);
            inflight_ = true;
            has_data = true;
        }
    }

    if (should_close) {
        boost::system::error_code ignored;
        if (desc_.is_open())
            desc_.close(ignored);

        return;
    }

    if (!has_data)
        return;

    asio::async_write(
        desc_,
        asio::buffer(writing_buf_.data(), writing_buf_.size()),
        asio::bind_executor(
            strand_,
            [self = shared_from_this()](const boost::system::error_code& ec, size_t bytes_written) {
                self->on_written(ec, bytes_written);
            }
        )
    );
}

void Async_Pipe_Writer::on_written(const boost::system::error_code& ec, size_t /*bytes_written*/)
{
    writing_buf_.clear();

    {
        std::lock_guard<std::mutex> lock(mtx_);
        inflight_ = false;
    }

    if (ec) {
        writing_buf_.shrink_to_fit();
        abort_on_strand();
        return;
    }

    do_write();
}

Async_Pipe_Reader::Async_Pipe_Reader(asio::io_context& ioc,
                                     Pipe_Strand strand,
                                     size_t chunk_size,
                                     Data_Callback on_data,
                                     Eof_Callback on_eof)
    : strand_(std::move(strand)),
      desc_(ioc),
      chunk_size_(chunk_size),
      on_data_(std::move(on_data)),
      on_eof_(std::move(on_eof))
{
}

Async_Pipe_Reader::~Async_Pipe_Reader()
{
    boost::system::error_code ignored;
    if (desc_.is_open())
        desc_.close(ignored);
}

bool Async_Pipe_Reader::assign(int fd, std::error_code& ec)
{
    return assign_descriptor(desc_, fd, ec);
}

void Async_Pipe_Reader::start_on_strand()
{
    if (done_)
        return;

    if (!desc_.is_open()) {
        done_ = true;
        on_data_ = nullptr;

        auto eof_cb = std::move(on_eof_);
        if (eof_cb)
            eof_cb();

        return;
    }

    buf_.resize(chunk_size_);
    start_read();
}

void Async_Pipe_Reader::close_on_strand()
{
    done_ = true;

    boost::system::error_code ignored;
    if (desc_.is_open())
        desc_.close(ignored);

    buf_.clear();
    buf_.shrink_to_fit();
    on_data_ = nullptr;
    on_eof_ = nullptr;
}

bool Async_Pipe_Reader::is_done() const noexcept
{
    return done_;
}

void Async_Pipe_Reader::start_read()
{
    desc_.async_read_some(
        asio::buffer(buf_.data(), buf_.size()),
        asio::bind_executor(
            strand_,
            [self = shared_from_this()](const boost::system::error_code& ec, size_t bytes_read) {
                self->on_read(ec, bytes_read);
            }
        )
    );
}

void Async_Pipe_Reader::on_read(const boost::system::error_code& ec, size_t bytes_read)
{
    if (bytes_read > 0 && on_data_)
        on_data_(std::string_view(buf_.data(), bytes_read));

    if (ec || done_) {
        boost::system::error_code ignored;
        if (desc_.is_open())
            desc_.close(ignored);

        buf_.clear();
        buf_.shrink_to_fit();
        done_ = true;
        on_data_ = nullptr;

        auto eof_cb = std::move(on_eof_);
        if (eof_cb)
            eof_cb();

        return;
    }

    start_read();
}

} // namespace: proc
