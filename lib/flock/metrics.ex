defmodule Flock.Metrics do
  @moduledoc """
  Read-only cluster snapshots and Telemetry events. Snapshots contain counts
  by start module, without worker arguments, keys or application state.

      Flock.Metrics.snapshot() |> Enum.map(&{&1.node, &1.workers})

  See the [event reference](telemetry.html) for measurements and metadata.
  """

  @doc """
  Collect one row per visible coordinator in parallel. Unresponsive members
  return `:unavailable` and no counts. Disconnected BEAM peers are invisible.

      Flock.Metrics.snapshot(MyApp.Coordinator, 500)
  """
  def snapshot(server \\ Flock, timeout \\ 350) do
    namespace = :persistent_term.get({Flock, server})

    :pg.get_members(Flock.Groups, {namespace, :metrics})
    |> Task.async_stream(&read(&1, timeout), max_concurrency: 32, timeout: :infinity)
    |> Enum.map(fn {:ok, row} -> row end)
    |> Enum.sort_by(& &1.node)
  end

  defp read(pid, timeout) do
    GenServer.call(pid, :metrics, timeout)
  catch
    :exit, _ -> %{node: node(pid), status: :unavailable}
  end

  @doc """
  Lists events for `:telemetry.attach_many/4`.

      Flock.Metrics.events()
  """
  def events do
    [
      [:flock, :coordinator, :sample],
      [:flock, :session, :change],
      [:flock, :lock, :attempt],
      [:flock, :child, :start],
      [:flock, :child, :stop],
      [:flock, :child, :failure],
      [:flock, :checkpoint, :save],
      [:flock, :handoff, :transfer],
      [:flock, :handoff, :restore]
    ]
  end

  @doc false
  def row(state, status) do
    workers = Enum.map(state.active, fn {lock_id, _} -> Map.fetch!(state.wanted, lock_id) end)

    counts(state)
    |> Map.merge(%{
      node: node(),
      status: status,
      weight: Enum.reduce(workers, 0, fn entry, total -> total + entry.placement.weight end),
      modules: Enum.frequencies_by(workers, &elem(&1.spec.start, 0))
    })
  end

  @doc false
  def sample(state, status) do
    weight =
      Enum.reduce(state.active, 0, fn {lock_id, _}, total ->
        total + state.wanted[lock_id].placement.weight
      end)

    nodes =
      :pg.get_members(Flock.Groups, {state.namespace, :metrics})
      |> Enum.map(&node/1)
      |> Enum.uniq()
      |> length()

    emit(
      state,
      [:coordinator, :sample],
      %{status: status},
      Map.merge(counts(state), %{weight: weight, nodes: nodes})
    )
  end

  defp counts(state),
    do: %{
      workers: map_size(state.active),
      declared: map_size(state.wanted),
      incoming: map_size(state.incoming)
    }

  @doc false
  def emit(state, event, metadata, measurements \\ %{count: 1}) do
    :telemetry.execute(
      [:flock | event],
      measurements,
      Map.merge(metadata, %{node: node(), namespace: state.namespace})
    )
  end

  @doc false
  def timed(state, event, metadata, operation) do
    started = System.monotonic_time()
    result = operation.()
    elapsed = System.monotonic_time() - started

    emit(state, event, Map.put(metadata, :result, outcome(result)), %{duration: elapsed, count: 1})

    result
  end

  defp outcome({:ok, true}), do: :acquired
  defp outcome({:ok, false}), do: :busy
  defp outcome({:ok, _, _}), do: :ok
  defp outcome(result) when result in [:ok, :defer], do: result
  defp outcome(_), do: :error
end
