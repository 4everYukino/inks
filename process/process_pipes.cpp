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

Pipe_Writer::Pipe_Writer(asio::io_context& ioc, Pipe_Strand strand)
    : strand_(std::move(strand)),
      desc_(ioc)
{
}

Pipe_Writer::~Pipe_Writer() = default;

bool Pipe_Writer::assign(int fd, std::error_code& ec)
{
    return assign_descriptor(desc_, fd, ec);
}

bool Pipe_Writer::write(std::string_view data)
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

void Pipe_Writer::close()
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

void Pipe_Writer::abort()
{
    {
        std::lock_guard<std::mutex> lock(mtx_);
        closed_ = true;
        writing_ = false;
        pending_buf_.clear();
        pending_buf_.shrink_to_fit();
    }

    // Only shrink writing_buf_ when no async_write currently references it.
    if (!inflight_) {
        writing_buf_.clear();
        writing_buf_.shrink_to_fit();
    }

    boost::system::error_code ignored;
    if (desc_.is_open())
        desc_.close(ignored);
}

void Pipe_Writer::do_write()
{
    const bool open = desc_.is_open();
    bool should_close = false;
    bool has_data = false;
    bool release_writing_buf = false;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (closed_ || !open) {
            closed_ = true;
            writing_ = false;
            pending_buf_.clear();
            pending_buf_.shrink_to_fit();
            release_writing_buf = true;
        } else if (pending_buf_.empty()) {
            writing_ = false;

            if (close_requested_) {
                closed_ = true;
                should_close = true;
                pending_buf_.shrink_to_fit();
                release_writing_buf = true;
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

    if (release_writing_buf) {
        writing_buf_.clear();
        writing_buf_.shrink_to_fit();
    }

    if (should_close) {
        boost::system::error_code ignored;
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

void Pipe_Writer::on_written(const boost::system::error_code& ec, size_t /*bytes_written*/)
{
    writing_buf_.clear();
    inflight_ = false;

    if (ec) {
        abort();
        return;
    }

    do_write();
}

Pipe_Reader::Pipe_Reader(asio::io_context& ioc,
                         Pipe_Strand strand,
                         size_t buf_size,
                         Data_Fn on_data,
                         Eof_Fn on_eof)
    : strand_(std::move(strand)),
      desc_(ioc),
      buf_size_(buf_size),
      on_data_(std::move(on_data)),
      on_eof_(std::move(on_eof))
{
}

Pipe_Reader::~Pipe_Reader() = default;

bool Pipe_Reader::assign(int fd, std::error_code& ec)
{
    return assign_descriptor(desc_, fd, ec);
}

void Pipe_Reader::start()
{
    if (done_ || !buf_.empty())
        return;

    if (!desc_.is_open()) {
        finish();
        return;
    }

    buf_.resize(buf_size_);
    do_read();
}

bool Pipe_Reader::done() const noexcept
{
    return done_;
}

void Pipe_Reader::do_read()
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

void Pipe_Reader::on_read(const boost::system::error_code& ec, size_t bytes_read)
{
    if (bytes_read > 0 && on_data_)
        on_data_(std::string_view(buf_.data(), bytes_read));

    if (ec) {
        finish();
        return;
    }

    do_read();
}

void Pipe_Reader::finish()
{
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
}

} // namespace: proc
