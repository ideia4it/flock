defmodule Flock.DynamicSupervisor do
  @moduledoc """
  A named set of dynamic declarations. Start the same pool on each node.
  Declarations are sent to currently visible pool members. Reconcile them from
  your application on joins and after partitions or pool restarts.
  """
  @doc "Returns an OTP child specification for a named pool."
  def child_spec(opts) do
    name = Keyword.fetch!(opts, :name)
    %{id: name, start: {Flock.Declarations, :start_link, [opts]}}
  end

  @doc "Declares a permanent child and waits for a visible owner. Timeout leaves the declaration active."
  def ensure_child(pool, child, opts) do
    key = Keyword.fetch!(opts, :key)
    spec = Supervisor.child_spec(child, [])
    {server, ns} = GenServer.call(pool, :info)

    with :ok <- broadcast(ns, pool, {:add, key, spec}) do
      await(server, key, System.monotonic_time(:millisecond) + Keyword.get(opts, :timeout, 1000))
    end
  end

  defp await(server, key, deadline) do
    case Flock.whereis(key, server) do
      nil ->
        if System.monotonic_time(:millisecond) >= deadline do
          {:error, :timeout}
        else
          receive do
          after
            10 -> await(server, key, deadline)
          end
        end

      pid ->
        {:ok, pid}
    end
  end

  @doc "Withdraws a key on currently connected pool members. Stop its source of redeclarations first."
  def terminate_child(pool, key) do
    {_, ns} = GenServer.call(pool, :info)
    broadcast(ns, pool, {:remove, key})
  end

  defp broadcast(ns, pool, msg) do
    :pg.get_members(Flock.Groups, {ns, :pool, pool})
    |> Enum.reduce_while(:ok, fn pid, _ ->
      case GenServer.call(pid, msg, :infinity) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
