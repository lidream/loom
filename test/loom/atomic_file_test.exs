defmodule Loom.AtomicFileTest do
  use ExUnit.Case, async: true

  alias Loom.AtomicFile

  @moduletag :tmp_dir

  test "writes atomically and rotates .bak when backup: true", %{tmp_dir: dir} do
    path = Path.join(dir, "state.json")

    assert :ok = AtomicFile.write!(path, ~s({"v":1}), backup: true)
    assert File.read!(path) == ~s({"v":1})
    refute File.exists?(path <> ".bak")

    assert :ok = AtomicFile.write!(path, ~s({"v":2}), backup: true)
    assert File.read!(path) == ~s({"v":2})
    assert File.read!(path <> ".bak") == ~s({"v":1})
  end

  test "applies requested file mode before rename", %{tmp_dir: dir} do
    path = Path.join(dir, "secret.json")

    assert :ok = AtomicFile.write!(path, "secret", mode: 0o600)
    assert Bitwise.band(File.stat!(path).mode, 0o777) == 0o600
  end

  test "recovers from .bak and moves corrupt primary file aside", %{tmp_dir: dir} do
    path = Path.join(dir, "config.json")
    parse = fn body -> case Jason.decode(body) do {:ok, %{} = m} -> {:ok, m}; _ -> :error end end

    assert :ok = AtomicFile.write!(path, ~s({"ok":true}), backup: true)
    assert :ok = AtomicFile.write!(path, ~s({"ok":2}), backup: true)
    # Simulate a torn/corrupt primary file.
    File.write!(path, "{corrupt")

    assert {:ok, %{"ok" => true}} = AtomicFile.read_with_backup(path, parse)
    assert Enum.any?(File.ls!(dir), &String.starts_with?(&1, "config.json.bad-"))
  end

  test "returns {:error, {:corrupt, aside}} when no valid backup exists", %{tmp_dir: dir} do
    path = Path.join(dir, "broken.json")
    parse = fn body -> case Jason.decode(body) do {:ok, %{} = m} -> {:ok, m}; _ -> :error end end

    File.write!(path, "not json")

    assert {:error, {:corrupt, aside}} = AtomicFile.read_with_backup(path, parse)
    assert File.exists?(aside)
    refute File.exists?(path)
  end

  test "returns {:error, :enoent} when primary file is missing", %{tmp_dir: dir} do
    path = Path.join(dir, "missing.json")
    assert {:error, :enoent} = AtomicFile.read_with_backup(path, fn _ -> {:ok, :never} end)
  end
end
