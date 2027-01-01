defmodule Flock.Runner do
  @moduledoc false
  # OTP parent of one worker. Everything that can block on application code runs
  # here: init, terminate, snapshots and checkpoint storage. The coordinator only
  # exchanges messages with runners, so it stays free to watch its session.
  #
  # A runner reports `:started` or `:kept` while it lives. Its exit reason carries
  # the outcome, and the worker is always gone by then.
  use GenServer, restart: :temporary, shutdown: :infinity
  require Logger
  alias Flock.{Guard, Handoff, Metrics, Transfer}

  # The exit reason is the only report of an outcome, so the caller must monitor
  # the runner before it does any work. Its guard must be in place by then too.
  def start(supervisor, arguments) do
    {:ok, runner} = DynamicSupervisor.start_child(supervisor, {__MODULE__, arguments})
    {:ok, guard} = DynamicSupervisor.start_child(supervisor, {Guard, runner})
    monitor = Process.monitor(runner, tag: {:runner_down, arguments.lock_id})
    send(runner, {:start, guard})
    {runner, monitor}
  end

  def start_link(arguments), do: GenServer.start_link(__MODULE__, arguments)

  def stop(runner), do: send(runner, :stop)
  def move(runner, reason, destination), do: send(runner, {:move, reason, destination})

  # A blocked init answers nobody and may trap exits, so killing only its parent
  # could leave it running. A dead runner spawns nothing more, which makes the
  # scan for its children final.
  def abort([]), do: :ok

  def abort(runners) do
    kill(runners)
    parents = MapSet.new(runners)

    kill(
      for pid <- Process.list(),
          {:parent, parent} <- [Process.info(pid, :parent)],
          parent in parents,
          do: pid
    )
  end

  defp kill(pids) do
    pids
    |> Enum.map(fn pid ->
      monitor = Process.monitor(pid)
      Process.exit(pid, :kill)
      monitor
    end)
    |> Enum.each(&await_down(&1, :infinity))
  end

  defp await_down(monitor, timeout) do
    receive do
      {:DOWN, ^monitor, _, _, _} -> :ok
    after
      timeout -> :timeout
    end
  end

  @impl true
  def init(arguments) do
    Process.flag(:trap_exit, true)
    Process.monitor(arguments.coordinator)
    {:ok, Map.merge(arguments, %{pid: nil, monitor: nil})}
  end

  @impl true
  def handle_info({:start, guard}, state) do
    with {:ok, snapshot} <- load(state), {:ok, pid} <- launch(state.entry) do
      state = %{state | pid: pid, monitor: Process.monitor(pid)}

      if restore(state, snapshot) == :ok do
        Guard.release(guard)
        send(state.coordinator, {:started, state.lock_id, self(), pid})
        schedule_checkpoint(state.entry)
        {:noreply, state}
      else
        finish(state, :restore)
      end
    else
      _ -> finish(state, :startup)
    end
  end

  def handle_info(:stop, state), do: finish(state, :stopped)

  def handle_info({:DOWN, monitor, _, _, _}, %{monitor: monitor} = state),
    do: finish(state, :exited)

  def handle_info({:DOWN, _, _, coordinator, _}, %{coordinator: coordinator} = state),
    do: finish(state, :stopped)

  def handle_info(:checkpoint, state) do
    Metrics.timed(state, [:checkpoint, :save], %{}, fn ->
      attend(state, fn -> checkpoint(state) end)
    end)

    schedule_checkpoint(state.entry)
    {:noreply, state}
  end

  def handle_info({:move, reason, destination}, state) do
    result =
      Metrics.timed(state, [:handoff, :transfer], %{reason: reason}, fn ->
        attend(state, fn -> transfer(state, reason, destination) end)
      end)

    case result do
      {:ok, target, token} ->
        finish(state, {:moved, target, token})

      _ when reason == :drain ->
        finish(state, :stopped)

      _ ->
        send(state.coordinator, {:kept, state.lock_id, self(), result})
        {:noreply, state}
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  defp finish(state, outcome), do: {:stop, {:shutdown, outcome}, state}

  defp load(%{snapshot: nil} = state) do
    case Handoff.load(state.namespace, state.entry) do
      :not_found -> {:ok, :fresh}
      {:ok, snapshot} -> {:ok, {:restore, snapshot}}
      _ -> :error
    end
  end

  defp load(state), do: {:ok, {:restore, state.snapshot}}

  defp launch(%{key: key, spec: %{start: {module, function, arguments}} = spec}) do
    with :ok <- :supervisor.check_childspecs([spec]),
         result when elem(result, 0) == :ok <- apply(module, function, arguments) do
      {:ok, elem(result, 1)}
    else
      :ignore -> :ignore
      error -> failed(key, inspect(error))
    end
  catch
    kind, reason -> failed(key, Exception.format(kind, reason, __STACKTRACE__))
  end

  defp failed(key, reason) do
    Logger.error("Flock could not start #{inspect(key)}: #{reason}")
    :error
  end

  defp restore(_, :fresh), do: :ok

  defp restore(state, {:restore, snapshot}) do
    Metrics.timed(state, [:handoff, :restore], %{}, fn ->
      Handoff.restore(state.pid, state.entry, snapshot)
    end)
  end

  # Snapshots and storage may use their whole timeout while the worker keeps
  # running. The operation runs in a task so that a stop request takes effect at
  # once. It then ends on its own: its snapshot was complete, or the missing
  # worker fails it. A complete one still reaches its destination.
  defp attend(state, operation), do: await_task(Task.async(operation).ref, state)

  defp await_task(task, %{coordinator: coordinator} = state) do
    receive do
      {^task, result} ->
        Process.demonitor(task, [:flush])
        result

      {:DOWN, ^task, _, _, _} ->
        :error

      :stop ->
        stop_during(task, state)

      {:DOWN, _, _, ^coordinator, _} ->
        stop_during(task, state)
    end
  end

  # The main loop finishes on the repeated request, after the task has ended.
  defp stop_during(task, state) do
    stop_worker(state)
    result = await_task(task, state)
    send(self(), :stop)
    result
  end

  defp transfer(state, reason, destination) do
    Transfer.prepare(state.namespace, state.lock_id, state.pid, state.entry, reason, destination)
  end

  defp checkpoint(state) do
    with {:ok, snapshot} <- Handoff.capture(state.pid, state.entry, :checkpoint, nil) do
      Handoff.save(state.namespace, state.entry, snapshot)
    end
  end

  defp schedule_checkpoint(%{handoff: %{interval: interval}}) when is_integer(interval),
    do: Process.send_after(self(), :checkpoint, interval)

  defp schedule_checkpoint(_), do: :ok

  @impl true
  def terminate(_, state), do: stop_worker(state)

  # The same shutdown contract as an OTP supervisor. Only the parent can request
  # it: a GenServer that traps exits ignores the signal from anyone else. Calling
  # this again for a dead worker returns immediately.
  defp stop_worker(%{pid: nil}), do: :ok

  defp stop_worker(state) do
    Process.demonitor(state.monitor, [:flush])
    monitor = Process.monitor(state.pid)
    {signal, timeout} = shutdown(state.entry.spec)
    Process.exit(state.pid, signal)

    if await_down(monitor, timeout) == :timeout do
      Process.exit(state.pid, :kill)
      await_down(monitor, :infinity)
    end

    :ok
  end

  defp shutdown(%{shutdown: :brutal_kill}), do: {:kill, :infinity}
  defp shutdown(%{shutdown: timeout}), do: {:shutdown, timeout}
  defp shutdown(%{type: :supervisor}), do: {:shutdown, :infinity}
  defp shutdown(_), do: {:shutdown, 5_000}
end
