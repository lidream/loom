defmodule Loom.AtomicFile do
  @moduledoc """
  Crash-safe file replacement with `fsync` and optional `.bak` fallback.

  `File.write!/2` followed by `File.rename!/2` is atomic with respect to
  concurrent readers, but without `fsync` on the temporary file a power loss or
  kernel panic can commit the directory rename before the file's data blocks
  reach disk — leaving a zero-byte JSON file behind.

  `write!/3` flushes the temporary file to disk with `:file.sync/1` before
  renaming it into place, and when `backup: true` is passed, keeps the previous
  version at `<path>.bak` (via hard link on the same filesystem, falling back
  to copy) so `read_with_backup/2` can recover automatically if the primary
  file is ever corrupted.
  """

  require Logger

  @doc """
  Write `data` to `path` atomically with `fsync`.

  Options:
    * `:mode` - integer file mode (e.g. `0o600`) applied before rename.
    * `:backup` - when `true`, preserve the previous `path` at `path <> ".bak"`
      before replacing it. Defaults to `false`.
  """
  @spec write(Path.t(), iodata(), keyword()) :: :ok | {:error, term()}
  def write(path, data, opts \\ []) do
    dir = Path.dirname(path)
    mode = Keyword.get(opts, :mode)
    backup? = Keyword.get(opts, :backup, false)
    tmp = "#{path}.tmp.#{System.unique_integer([:positive, :monotonic])}"

    with :ok <- File.mkdir_p(dir),
         :ok <- write_and_sync(tmp, data),
         :ok <- maybe_chmod(tmp, mode) do
      if backup? and File.regular?(path), do: rotate_backup(path)

      case File.rename(tmp, path) do
        :ok ->
          :ok

        {:error, reason} ->
          File.rm(tmp)
          {:error, reason}
      end
    else
      {:error, reason} ->
        File.rm(tmp)
        {:error, reason}
    end
  end

  @doc "Same as `write/3`, raising on error."
  @spec write!(Path.t(), iodata(), keyword()) :: :ok
  def write!(path, data, opts \\ []) do
    case write(path, data, opts) do
      :ok -> :ok
      {:error, reason} -> raise File.Error, reason: reason, action: "write to file", path: path
    end
  end

  @doc """
  Read `path` and pass its binary body to `parse_fn`.

  `parse_fn` should return `{:ok, value}` or `:error`.

  If `path` exists but fails to parse, it is moved aside to
  `<path>.bad-<unix_seconds>` (never silently overwritten) and `<path>.bak` is
  tried next. If the backup parses, it is returned with a warning log;
  otherwise `{:error, {:corrupt, aside}}` is returned.
  """
  @spec read_with_backup(Path.t(), (binary() -> {:ok, term()} | :error)) ::
          {:ok, term()} | {:error, :enoent | {:corrupt, Path.t()} | File.posix()}
  def read_with_backup(path, parse_fn) when is_function(parse_fn, 1) do
    case File.read(path) do
      {:ok, body} ->
        case parse_fn.(body) do
          {:ok, value} ->
            {:ok, value}

          :error ->
            aside = "#{path}.bad-#{System.os_time(:second)}"
            _ = File.rename(path, aside)
            recover_backup(path, aside, parse_fn)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp recover_backup(path, aside, parse_fn) do
    bak = path <> ".bak"

    with {:ok, body} <- File.read(bak),
         {:ok, value} <- parse_fn.(body) do
      Logger.warning(
        "Loom.AtomicFile recovered #{path} from #{bak}; moved corrupt file to #{aside}"
      )

      {:ok, value}
    else
      _ -> {:error, {:corrupt, aside}}
    end
  end

  defp write_and_sync(tmp, data) do
    case :file.open(tmp, [:write, :binary, :raw]) do
      {:ok, fd} ->
        try do
          with :ok <- :file.write(fd, data),
               :ok <- :file.sync(fd) do
            :ok
          end
        after
          :file.close(fd)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp maybe_chmod(_path, nil), do: :ok
  defp maybe_chmod(path, mode) when is_integer(mode), do: File.chmod(path, mode)

  # Hard-linking the old inode to `.bak` is O(1) and keeps the backup intact
  # when `tmp` is renamed over `path`; copy is the fallback for filesystems
  # that reject hard links.
  defp rotate_backup(path) do
    bak = path <> ".bak"
    _ = File.rm(bak)

    case File.ln(path, bak) do
      :ok ->
        :ok

      {:error, _} ->
        _ = File.cp(path, bak)
        :ok
    end
  end
end
