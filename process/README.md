```text
+---------------------------------------------------------------------------------------------------+
|                     Process_Engine: Async Execution & Process-Group Isolation                     |
+---------------------------------------------------------------------------------------------------+

[1. Engine Startup]
  Caller
    +-- Process_Engine::start()
          |-- ::signal(SIGPIPE, SIG_IGN) & prctl(PR_SET_CHILD_SUBREAPER, 1)
          +-- io_thread_ (io_context)         [Dedicated async I/O & lifecycle control]
                +-- Child_Reaper::start()
                      +-- signal_set(SIGCHLD).async_wait()

[2. Spawn & Bidirectional Async Streaming]
  Caller Thread(s)                             I/O Thread (io_ctx_ / child strand_)
  ----------------------------                 ------------------------------------
  Process_Engine::spawn(opts, cbs, ec)
    |-- proc::spawn(opts)
    |     |-- pipe2(O_CLOEXEC) + exec_err_pipe + pre-build argv/envp
    |     |-- fork()
    |     |     |-- [Child]: setpgid(0, 0) -> restore SIGPIPE/SIGCHLD -> dup2 -> execve/execvpe
    |     |     +-- [Parent]: setpgid(pid, pid) -> close child FDs -> read(exec_err_pipe)
    |     +-- O_NONBLOCK parent FDs -> Spawn_Result
    |-- bind FDs to Pipe_Writer / Pipe_Reader
    |-- Child_Process_Impl::start_io() ------> Pipe_Reader::start()
    |                                            |-- stdout_->async_read_some() -> on_stdout()
    |                                            +-- stderr_->async_read_some() -> on_stderr()
    +-- Child_Reaper::watch(pid, pgid)

  child->write_stdin(data_view)
    +-- Pipe_Writer::write() -> append pending_buf_ -> post(strand_)
                                               --> Pipe_Writer::do_write()
                                                     |-- swap(writing_buf_, pending_buf_)
                                                     |-- asio::async_write(desc_, writing_buf_)
                                                     |-- clear() keeping capacity (zero realloc)
                                                     +-- if empty & close_requested -> close FD (EOF)

[3. Normal Exit & Orphan-Free Finalization]
  [Child exits] --(SIGCHLD)--> Child_Reaper::on_sigchld()
                                 +-- waitpid(-pgid, &wstatus, WNOHANG)  [reap leader & descendants]
                                       +-- Child_Process_Impl::notify_reaped(wstatus)
                                             |-- check ::killpg(pgid, 0) (cleanup orphan descendants)
                                             +-- try_finalize() once [reaped && group_exited && EOFs]
                                                   |-- close pipes & release buffers
                                                   |-- callbacks.on_exit(wstatus)
                                                   +-- Process_Engine::remove(pid)

[4. Non-Blocking Two-Phase Process-Group Termination]
  Caller / Process_Engine::stop()
    +-- Child_Process::terminate(grace)
          +-- post(strand_)
                |-- stdin_->abort()
                |-- ::killpg(pgid, SIGTERM)
                +-- kill_timer_.expires_after(grace)
                      |-- [Exited in time] --> cancel kill_timer_ -> EOFs -> on_exit() -> remove
                      +-- [Timed out] -------> ::killpg(pgid, SIGKILL) -> reap -> on_exit() -> remove
```
