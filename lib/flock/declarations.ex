defmodule Flock.Declarations do
  @moduledoc false
  use GenServer

  def start_link(options),
    do: GenServer.start_link(__MODULE__, options, Keyword.take(options, [:name]))

  @impl true
  def init(options) do
    Process.flag(:trap_exit, true)

    state = %{
      server: Keyword.get(options, :flock, Flock),
      specs: Map.new(Keyword.get(options, :initial, [])),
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
      namespace: nil
    }

    {:ok, attach(state)}
  end

  defp attach(state) do
    case Process.whereis(state.server) do
      nil ->
        Process.send_after(self(), :attach, 25)
        state

      pid ->
        ref = Process.monitor(pid)
        namespace = GenServer.call(pid, :namespace, :infinity)
        if state.pool, do: :pg.join(Flock.Groups, {namespace, :pool, state.pool}, self())

        Enum.each(state.specs, fn {key, spec} ->
          :ok = GenServer.call(pid, {:declare, self(), key, spec}, :infinity)
        end)

        %{state | monitor: ref, namespace: namespace}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, _, _, _}, %{monitor: ref} = state) do
    if state.pool, do: :pg.leave(Flock.Groups, {state.namespace, :pool, state.pool}, self())
    {:noreply, attach(%{state | monitor: nil})}
  end

  def handle_info(:attach, state), do: {:noreply, attach(state)}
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

  def handle_call({:add, key, spec}, _, state) do
    case state.specs do
      %{^key => ^spec} ->
        {:reply, :ok, state}

      %{^key => _} ->
        {:reply, {:error, :conflict}, state}

      _ ->
        case call(state.server, {:declare, self(), key, spec}) do
          :ok -> {:reply, :added, put_in(state.specs[key], spec)}
          error -> {:reply, error, state}
        end
    end
  end

  def handle_call({:remove, key}, _, state) do
    call(state.server, {:remove, self(), key})
    {:reply, :ok, %{state | specs: Map.delete(state.specs, key)}}
  end

  defp call(server, message) do
    GenServer.call(server, message, :infinity)
  catch
    :exit, _ -> {:error, :unavailable}
  end
end
