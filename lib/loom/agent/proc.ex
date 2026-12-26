defmodule Loom.Agent.Proc do
  @moduledoc """
  An agent CLI that outlives the node: stdin a FIFO, stdout a file, in a
  session of its own. What lets a restart leave a turn running and pick it up
  again afterwards.

  A port ties the CLI's stdio to this node's pipes, so a restart closes them.
  Measured on a two-step shell task, with both pipes closed after the first
  tool call had started:

    * Claude Code (2.1.312) finished the turn — both steps and the reply, all
      in its own transcript — and exited 0. But its output had nowhere to go.
    * Kiro (1.28.1) took EOF on stdin as "quit" and exited 0 after the first
      step, abandoning the rest.

  So neither is spawned on a port:

    * stdin is a FIFO the CLI opens read-write (`<>`), so it never sees EOF,
      whoever comes and goes on the other end;
    * stdout is appended to a file, which never breaks and keeps everything
      said while nobody was reading;
    * `setsid` puts it in a session of its own, and `sh` stays as its parent
      to record its pid and exit status.

  Measured the same way: a Kiro turn left mid-tool for 25 s finished both
  steps, and after reattaching the same process took the next prompt.

  Output is read on a timer (`@poll_ms`) from an offset kept here. After each
  batch the backend saves its decoding state beside it (`checkpoint/2`), so
  `adopt/1` hands back exactly the offset and the state that go together — no
  replay, nothing decoded twice. systemd must not kill the CLI when the node
  stops: `KillMode=process` in `rel/systemd/loom.service`.

  Everything lives in `<session>/proc/`: `in`, `out`, `err`, `pid`, `status`,
  `state`.
  """

  alias Loom.Agent.Store

  defstruct [:dir, :pid, :in, :out, :ref, :timer, offset: 0, idle_polls: 0]

  @type t :: %__MODULE__{}

  # Fast enough that streamed text reads as streaming; backs off when idle so
  # warm processes sitting between turns do not burn CPU/syscalls at 20 Hz.
  @poll_ms 50
  @poll_warm_ms 150
  @poll_slow_ms 500
  @poll_idle_ms 2_000

  # Recognises our own `sh` in `/proc/<pid>/cmdline` — a pid alone may have
  # been reused by the time a node comes back.
  @marker "loom-agent"

  @script """
  exec </dev/null >/dev/null 2>&1
  d=$1; shift
  echo $$ > "$d/pid"
  "$@" <>"$d/in" >>"$d/out" 2>>"$d/err"
  echo $? > "$d/status"
  """

  @doc "Where a session's process keeps its files."
  def dir(session_id), do: Path.join(Store.session_dir(session_id), "proc")

  @doc """
  Start `exe args` in `cwd`, detached. Returns once its pid is known; the
  first poll is already scheduled on the calling process.
  """
  @spec spawn(String.t(), String.t(), [String.t()], String.t()) :: {:ok, t} | {:error, term()}
  def spawn(session_id, exe, args, cwd) do
    dir = dir(session_id)
    File.mkdir_p!(dir)
    Enum.each(~w(pid status out err in state), &File.rm(Path.join(dir, &1)))

    with :ok <- run("mkfifo", [Path.join(dir, "in")], dir),
         :ok <- File.write(Path.join(dir, "out"), ""),
         # Who is asking, for what the agent runs to tell Loom: `loom-notice`.
         :ok <-
           spawn_detached(dir, exe, args, cwd, [
             {"LOOM_SESSION_ID", session_id},
             {"LOOM_CLI", Loom.Nodes.cli_path()}
           ]),
         {:ok, pid} <- await_pid(dir, 200) do
      open(dir, pid, 0)
    end
  end

  defp spawn_detached(dir, exe, args, cwd, env) do
    if System.find_executable("setsid") do
      run("setsid", ["-f", "sh", "-c", @script, @marker, dir, exe | args], cwd, env)
    else
      # macOS and BSDs lack GNU `setsid -f`; detach via a backgrounded subshell
      # with stdio closed so the child survives even if the parent exits.
      wrapper =
        ~s(script=$1; marker=$2; dir=$3; shift 3; nohup sh -c "$script" "$marker" "$dir" "$@" </dev/null >/dev/null 2>&1 &)

      run("sh", ["-c", wrapper, "_", @script, @marker, dir, exe | args], cwd, env)
    end
  end

  @doc """
  Take back the process a previous node left behind, with the decoding state
  saved at the offset it had reached. Also when the process has since died:
  what it said before dying is still in the file, and the first polls read
  it before reporting the exit.
  """
  @spec adopt(String.t()) :: {:ok, t, map()} | :error
  def adopt(session_id) do
    dir = dir(session_id)

    with {:ok, bin} <- File.read(Path.join(dir, "state")),
         %{offset: offset, state: state} <- :erlang.binary_to_term(bin, [:safe]),
         {:ok, raw} <- File.read(Path.join(dir, "pid")),
         {pid, _} <- Integer.parse(raw),
         {:ok, proc} <- open(dir, pid, offset) do
      {:ok, proc, state}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  defp open(dir, pid, offset) do
    with {:ok, input} <- :file.open(Path.join(dir, "in"), [:read, :write, :raw, :binary]),
         {:ok, out} <- :file.open(Path.join(dir, "out"), [:read, :raw, :binary]),
         {:ok, _} <- :file.position(out, offset) do
      ref = make_ref()
      timer = Process.send_after(self(), {:loom_proc, ref}, @poll_ms)

      {:ok,
       %__MODULE__{
         dir: dir,
         pid: pid,
         in: input,
         out: out,
         ref: ref,
         timer: timer,
         offset: offset,
         idle_polls: 0
       }}
    end
  end

  @doc "Write to the process's stdin."
  def write(%__MODULE__{in: input}, data) do
    case :file.write(input, data) do
      :ok -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Reset polling backoff to active speed right away (e.g. right after writing a
  new prompt or control message to a warm idle process).
  """
  def wake(%__MODULE__{} = proc) do
    proc = cancel_timer(proc)
    timer = Process.send_after(self(), {:loom_proc, proc.ref}, @poll_ms)
    %{proc | timer: timer, idle_polls: 0}
  end

  @doc """
  One poll: whatever the process wrote since the last, and whether it is
  still there. An exit is reported only once its output has been drained.
  The next poll is scheduled unless it has exited.
  """
  @spec poll(t) :: {binary(), t, :alive | {:exited, integer() | nil}}
  def poll(proc) do
    proc = cancel_timer(proc)
    # Liveness first: whatever a process wrote before it died is then
    # certain to be in this read.
    alive? = alive?(proc)
    data = read_all(proc.out, [])
    idle_polls = if data == "", do: proc.idle_polls + 1, else: 0
    proc = %{proc | offset: proc.offset + byte_size(data), idle_polls: idle_polls}

    if alive? or data != "" do
      proc = schedule(proc)
      {data, proc, :alive}
    else
      # Nothing left to adopt.
      close(proc)
      File.rm(Path.join(proc.dir, "state"))
      {"", proc, {:exited, exit_status(proc)}}
    end
  end

  defp schedule(proc) do
    delay = poll_interval(proc.idle_polls)
    %{proc | timer: Process.send_after(self(), {:loom_proc, proc.ref}, delay)}
  end

  # Active streaming stays at 50 ms (~2 s grace for TTFT/tool calls), then
  # backs off smoothly down to 2 s while a warm process sits idle.
  defp poll_interval(idle) when idle <= 40, do: @poll_ms
  defp poll_interval(idle) when idle <= 60, do: @poll_warm_ms
  defp poll_interval(idle) when idle <= 80, do: @poll_slow_ms
  defp poll_interval(_idle), do: @poll_idle_ms

  defp cancel_timer(%{timer: nil} = proc), do: proc

  defp cancel_timer(%{timer: timer} = proc) do
    Process.cancel_timer(timer)
    %{proc | timer: nil}
  end

  defp read_all(out, acc) do
    case :file.read(out, 1_048_576) do
      {:ok, data} -> read_all(out, [acc | data])
      _ -> IO.iodata_to_binary(acc)
    end
  end

  @doc """
  Save the backend's decoding state as of `proc.offset`: what `adopt/1`
  resumes from. Written aside and renamed, so a node killed mid-write leaves
  the previous one.
  """
  def checkpoint(%__MODULE__{dir: dir, offset: offset}, state) do
    path = Path.join(dir, "state")
    Loom.AtomicFile.write(path, :erlang.term_to_binary(%{offset: offset, state: state}))
  end

  @doc """
  Whether our process is still running.

  On Linux, only a missing `/proc/<pid>` means it is gone. Any other read error
  (`:emfile` when the node is out of descriptors) says nothing about the
  process, and calling it dead orphaned live agents: the turn was reported
  failed while the process ran on with no one reading it.

  On non-Linux Unix (macOS), falls back to `ps -o args= -p <pid>`.
  """
  def alive?(%__MODULE__{dir: dir, pid: pid}) do
    if :os.type() == {:unix, :linux} do
      case File.read("/proc/#{pid}/cmdline") do
        {:ok, cmdline} -> String.contains?(cmdline, @marker) and String.contains?(cmdline, dir)
        {:error, reason} when reason in [:enoent, :esrch] -> false
        {:error, _unknown} -> true
      end
    else
      case System.cmd("ps", ["-o", "args=", "-p", Integer.to_string(pid)], stderr_to_stdout: true) do
        {cmdline, 0} -> String.contains?(cmdline, @marker) and String.contains?(cmdline, dir)
        _ -> false
      end
    end
  end

  defp exit_status(%__MODULE__{dir: dir}) do
    with {:ok, raw} <- File.read(Path.join(dir, "status")),
         {status, _} <- Integer.parse(raw) do
      status
    else
      _ -> nil
    end
  end

  @doc "Let go of the process and leave it running: the node is going away."
  def close(%__MODULE__{in: input, out: out} = proc) do
    cancel_timer(proc)
    :file.close(input)
    :file.close(out)
    :ok
  end

  @doc "Kill the process and everything under it."
  def kill(%__MODULE__{} = proc) do
    Loom.Agent.Backend.ClaudeCode.kill_tree(proc.pid)
    close(proc)
    File.rm(Path.join(proc.dir, "state"))
    :ok
  end

  defp run(binary, args, cwd, env \\ []) do
    case System.cmd(binary, args,
           cd: cwd,
           env: Loom.ChildEnv.cmd_env() ++ env,
           stderr_to_stdout: true
         ) do
      {_, 0} -> :ok
      {output, status} -> {:error, "#{binary} exited #{status}: #{String.trim(output)}"}
    end
  rescue
    e in ErlangError -> {:error, "#{binary}: #{Exception.message(e)}"}
  end

  defp await_pid(_dir, 0), do: {:error, "the agent process did not start"}

  defp await_pid(dir, tries) do
    with {:ok, raw} <- File.read(Path.join(dir, "pid")),
         {pid, _} <- Integer.parse(raw) do
      {:ok, pid}
    else
      _ ->
        Process.sleep(10)
        await_pid(dir, tries - 1)
    end
  end
end
