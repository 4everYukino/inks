```text
+---------------------------------------------------------------------------------------------------+
|                     Process_Engine: Async Execution & Process-Group Isolation                     |
+---------------------------------------------------------------------------------------------------+

[1. Engine Startup & Decoupled Threading]
  Caller
    +-- Process_Engine::start()
          |-- ::signal(SIGPIPE, SIG_IGN) & prctl(PR_SET_CHILD_SUBREAPER, 1)
          |-- worker_pool_ (N threads)        [Upstream preprocessing pool]
          +-- io_thread_ (io_context)         [Downstream I/O & lifecycle control]
                +-- Child_Reaper::start()
                      +-- signal_set(SIGCHLD).async_wait()

[2. Spawn & Bidirectional Async Streaming]
  Worker Thread (worker_pool_)                 I/O Thread (io_ctx_ / child strand_)
  ----------------------------                 ------------------------------------
  Process_Engine::post_preprocess(...)
    +-- Process_Engine::spawn(opts, cbs, ec)
          |-- spawn_posix_process(opts)
          |     |-- pipe2(O_CLOEXEC) + exec_err_pipe + pre-build argv/envp
          |     |-- fork()
          |     |     |-- [Child]: setpgid(0, 0) -> restore SIGPIPE/SIGCHLD -> dup2 -> execve/execvpe
          |     |     +-- [Parent]: setpgid(pid, pid) -> close child FDs -> read(exec_err_pipe)
          |     +-- O_NONBLOCK parent FDs -> Spawned_Process
          |-- bind FDs to Async_Pipe_Writer / Async_Pipe_Reader
          |-- Child_Process::start_io() -----> Async_Pipe_Reader::start_on_strand()
          |                                      |-- stdout_->async_read_some() -> on_stdout()
          |                                      +-- stderr_->async_read_some() -> on_stderr()
          +-- Child_Reaper::watch(pid, pgid)

  child->write_stdin(data_view)
    +-- Async_Pipe_Writer::write() -> append pending_buf_ -> post(strand_)
                                               --> Async_Pipe_Writer::do_write()
                                                     |-- swap(writing_buf_, pending_buf_)
                                                     |-- asio::async_write(desc_, writing_buf_)
                                                     |-- clear() keeping capacity (zero realloc)
                                                     +-- if empty & close_requested -> close FD (EOF)

[3. Normal Exit & Orphan-Free Finalization]
  [Child exits] --(SIGCHLD)--> Child_Reaper::on_sigchld()
                                 +-- waitpid(-pgid, &status, WNOHANG)   [reap leader & descendants]
                                       +-- Child_Process::notify_reaped()
                                             |-- decode WIFEXITED / WIFSIGNALED
                                             |-- check ::killpg(pgid, 0) (cleanup orphan descendants)
                                             +-- try_finalize() once [reaped && group_empty && EOFs]
                                                   |-- close pipes & release buffers
                                                   |-- callbacks.on_exit(status)
                                                   +-- Process_Engine::unregister_child(pid)

[4. Non-Blocking Two-Phase Process-Group Termination]
  Caller / Process_Engine::stop()
    +-- Child_Process::terminate(grace_timeout)
          +-- post(strand_)
                |-- stdin_->abort_on_strand()
                |-- ::killpg(pgid, SIGTERM)
                +-- kill_timer_.expires_after(grace_timeout)
                      |-- [Exited in time] --> cancel kill_timer_ -> EOFs -> on_exit() -> unregister
                      +-- [Timed out] -------> ::killpg(pgid, SIGKILL) -> reap -> on_exit() -> unregister
```
