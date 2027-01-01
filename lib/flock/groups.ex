defmodule Flock.Groups do
  @moduledoc false
  # Process groups only publish what coordinators and pools already know. The
  # scope can restart empty at any time, so every write tolerates its absence and
  # each publisher monitors the scope to repeat its memberships afterwards.

  @retry 25

  def members(group), do: :pg.get_members(__MODULE__, group)

  # :pg counts repeated joins, and one leave would then keep a stale member.
  def join(group, pid) do
    if pid in :pg.get_local_members(__MODULE__, group),
      do: :ok,
      else: write(fn -> :pg.join(__MODULE__, group, pid) end)
  end

  def leave(group, pid), do: write(fn -> :pg.leave(__MODULE__, group, pid) end)

  @doc false
  def monitor do
    pid = Process.whereis(__MODULE__)
    pid && Process.monitor(pid)
  end

  # Sends `:regroup` to the caller while the supervisor brings the scope back.
  def retry, do: Process.send_after(self(), :regroup, @retry)

  # The snapshot and subscription are atomic, so a fast start cannot be missed.
  def await(group, timeout) do
    {ref, pids} = :pg.monitor(__MODULE__, group)

    result =
      case pids do
        [pid | _] -> {:ok, pid}
        [] -> wait_for_join(ref, group, timeout)
      end

    write(fn -> :pg.demonitor(__MODULE__, ref) end)
    result
  catch
    :exit, _ -> {:error, :unavailable}
  end

  defp wait_for_join(ref, group, timeout) do
    receive do
      {^ref, :join, ^group, [pid | _]} -> {:ok, pid}
    after
      timeout -> {:error, :timeout}
    end
  end

  defp write(operation) do
    operation.()
    :ok
  catch
    :exit, _ -> :ok
  end
end
