defmodule Flock.DynamicSupervisor do
  @moduledoc """
  A named set of dynamic declarations. Start the same pool on each node.
  Declarations are sent to currently visible pool members. Reconcile them from
  your application on joins and after partitions or pool restarts.
  """
  @doc "Returns an OTP child specification for a named pool."
  def child_spec(options) do
    name = Keyword.fetch!(options, :name)
    %{id: name, start: {Flock.Declarations, :start_link, [options]}}
  end

  @doc "Declares a permanent child and waits for a visible owner. Timeout leaves the declaration active."
  def ensure_child(pool, child, options) do
    key = Keyword.fetch!(options, :key)
    spec = Supervisor.child_spec(child, [])
    {_, namespace} = GenServer.call(pool, :info)

    targets = members(namespace, pool)

    with :ok <- broadcast(targets, {:check, key, spec}), :ok <- add(targets, key, spec, []) do
      await({namespace, :worker, key}, Keyword.get(options, :timeout, 1000))
    end
  end

  # The initial snapshot and subscription are atomic, so even a fast start
  # between broadcasting and waiting cannot be missed.
  defp await(group, timeout) do
    {ref, pids} = :pg.monitor(Flock.Groups, group)

    try do
      case pids do
        [pid | _] -> {:ok, pid}
        [] -> wait_for_join(ref, group, timeout)
      end
    after
      :pg.demonitor(Flock.Groups, ref)
    end
  end

  defp wait_for_join(ref, group, timeout) do
    receive do
      {^ref, :join, ^group, [pid | _]} -> {:ok, pid}
    after
      timeout -> {:error, :timeout}
    end
  end

  @doc "Withdraws a key on currently connected pool members. Stop its source of redeclarations first."
  def terminate_child(pool, key) do
    {_, namespace} = GenServer.call(pool, :info)
    owner = :pg.get_members(Flock.Groups, {namespace, :worker, key}) |> List.first()

    members(namespace, pool)
    |> Enum.sort_by(fn pid -> is_pid(owner) and node(pid) == node(owner) end)
    |> broadcast({:remove, key})
  end

  defp members(namespace, pool) do
    [Process.whereis(pool) | :pg.get_members(Flock.Groups, {namespace, :pool, pool})]
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp add([], _, _, _), do: :ok

  defp add([pid | rest], key, spec, added) do
    case request(pid, {:add, key, spec}) do
      :ok ->
        add(rest, key, spec, added)

      :added ->
        add(rest, key, spec, [pid | added])

      error ->
        Enum.each(added, &request(&1, {:remove, key}))
        error
    end
  end

  defp broadcast(targets, message) do
    Enum.reduce_while(targets, :ok, fn pid, _ ->
      case request(pid, message) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  defp request(pid, message) do
    GenServer.call(pid, message)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
