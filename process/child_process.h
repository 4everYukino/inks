#ifndef CHILD_PROCESS_H
#define CHILD_PROCESS_H

#include <sys/types.h>

#include <chrono>
#include <string_view>

namespace proc {

class Child_Process
{
public:
    virtual ~Child_Process() = default;

    Child_Process(const Child_Process&) = delete;
    Child_Process& operator=(const Child_Process&) = delete;

    virtual pid_t pid() const noexcept = 0;
    virtual pid_t pgid() const noexcept = 0;
    virtual bool running() const noexcept = 0;

    // Thread-safe, non-blocking async stdin write using reusable double buffers.
    // Returns false if stdin is disabled, already closed, or the process has exited.
    virtual bool write_stdin(std::string_view data) = 0;

    // Gracefully closes stdin once all previously buffered bytes have been written.
    virtual void close_stdin() = 0;

    // Non-blocking two-phase process-group termination (SIGTERM -> grace -> SIGKILL).
    // Passing grace <= 0ms sends SIGKILL immediately.
    virtual void terminate() = 0;
    virtual void terminate(std::chrono::milliseconds grace) = 0;

protected:
    Child_Process() = default;
};

} // namespace: proc

#endif
