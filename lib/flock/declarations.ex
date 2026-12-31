defmodule Flock.Declarations do
  @moduledoc false
  use GenServer
  alias Flock.Groups

  def start_link(options),
    do: GenServer.start_link(__MODULE__, options, Keyword.take(options, [:name]))

  @impl true
  def init(options) do
    Process.flag(:trap_exit, true)

    state = %{
      server: Keyword.get(options, :flock, Flock),
      specs: Map.new(Keyword.get(options, :initial, [])),
      # Callers whose broadcast is still in flight, by key. A key without an
      # entry here has been confirmed by at least one successful request.
      pending: %{},
      defaults:
        Keyword.take(options, [
          :anti_affinity,
          :weight,
          :handoff,
          :version,
          :handoff_timeout,
          :checkpoint
        ]),
      pool: options[:name],
      monitor: nil,
      groups: nil,
      namespace: nil
    }

    {:ok, state |> attach() |> regroup()}
  end

  defp regroup(state) do
    groups = Groups.monitor()
    if is_nil(groups), do: Groups.retry()
    if state.pool && state.monitor, do: Groups.join(pool_group(state), self())
    %{state | groups: groups}
  end

  defp pool_group(state), do: {state.namespace, :pool, state.pool}

  defp attach(state) do
    case Process.whereis(state.server) do
      nil ->
        Process.send_after(self(), :attach, 25)
        state

      pid ->
        ref = Process.monitor(pid)
        namespace = GenServer.call(pid, :namespace, :infinity)
        state = %{state | monitor: ref, namespace: namespace}
        if state.pool, do: Groups.join(pool_group(state), self())

        Enum.each(state.specs, fn {key, spec} ->
          :ok = GenServer.call(pid, {:declare, self(), key, spec}, :infinity)
        end)

        state
    end
  end

  @impl true
  def handle_info({:DOWN, ref, _, _, _}, %{monitor: ref} = state) do
    if state.pool, do: Groups.leave(pool_group(state), self())
    {:noreply, attach(%{state | monitor: nil})}
  end

  def handle_info({:DOWN, ref, _, _, _}, %{groups: ref} = state),
    do: {:noreply, regroup(%{state | groups: nil})}

  def handle_info(:regroup, %{groups: nil} = state), do: {:noreply, regroup(state)}

  def handle_info(:attach, state), do: {:noreply, attach(state)}

  def handle_info({:commit, key, caller}, state) do
    if caller in Map.get(state.pending, key, []) do
      {:noreply, %{state | pending: Map.delete(state.pending, key)}}
    else
      {:noreply, state}
    end
  end

  # Undo only this caller's part. Another caller may already depend on the key.
  def handle_info({:rollback, key, caller}, state) do
    case state.pending do
      %{^key => [^caller]} -> {:noreply, withdraw(state, key)}
      %{^key => callers} -> {:noreply, put_in(state.pending[key], List.delete(callers, caller))}
      _ -> {:noreply, state}
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def handle_call(:info, _, state), do: {:reply, {state.defaults, state.namespace}, state}

  def handle_call({:check, _, _}, _, %{monitor: nil} = state),
    do: {:reply, {:error, :unavailable}, state}

  def handle_call({:check, key, spec}, _, state) do
    result =
      case state.specs do
        %{^key => ^spec} -> :ok
        %{^key => _} -> {:error, :conflict}
        _ -> :ok
      end

    {:reply, result, state}
  end

  def handle_call({:add, key, spec}, {caller, _}, state) do
    case state.specs do
      %{^key => ^spec} ->
        {:reply, :ok, join_pending(state, key, caller)}

      %{^key => _} ->
        {:reply, {:error, :conflict}, state}

      _ ->
        case call(state.server, {:declare, self(), key, spec}) do
          :ok ->
            specs = Map.put(state.specs, key, spec)

            {:reply, :added,
             %{state | specs: specs, pending: Map.put(state.pending, key, [caller])}}

          error ->
            {:reply, error, state}
        end
    end
  end

  def handle_call({:remove, key}, _, state), do: {:reply, :ok, withdraw(state, key)}

  defp join_pending(state, key, caller) do
    case state.pending do
      %{^key => callers} -> put_in(state.pending[key], Enum.uniq([caller | callers]))
      _ -> state
    end
  end

  defp withdraw(state, key) do
    call(state.server, {:remove, self(), key})
    %{state | specs: Map.delete(state.specs, key), pending: Map.delete(state.pending, key)}
  end

  defp call(server, message) do
    GenServer.call(server, message, :infinity)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
