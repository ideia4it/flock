defmodule Flock.Coordinator do
  @moduledoc false
  use GenServer, shutdown: :infinity
  alias Flock.{Discovery, Placement, Session}

  def start_link({options, _} = arguments),
    do: GenServer.start_link(__MODULE__, arguments, name: Keyword.get(options, :name, Flock))

  @impl true
  def init({options, drain_latch}) do
    Process.flag(:trap_exit, true)
    {:ok, worker_supervisor} = DynamicSupervisor.start_link(strategy: :one_for_one)

    connection_options =
      case Keyword.fetch(options, :connection) do
        {:ok, connection_options} ->
          connection_options

        :error ->
          Keyword.fetch!(options, :repo).config()
          |> Keyword.take([
            :username,
            :database,
            :password,
            :hostname,
            :port,
            :ssl,
            :socket_dir,
            :socket,
            :socket_options
          ])
      end

    state = %{
      namespace: Keyword.fetch!(options, :namespace),
      drain_latch: drain_latch,
      worker_supervisor: worker_supervisor,
      session: nil,
      connection_options: Keyword.put_new(connection_options, :connect_timeout, 1000),
      discovery:
        Discovery.new(Keyword.fetch!(options, :namespace), Keyword.get(options, :discovery, [])),
      connecting: %{},
      interval: Keyword.get(options, :interval, 250),
      timeout: Keyword.get(options, :query_timeout, 1000),
      balancer: Keyword.get(options, :balancer, Flock.Balancer),
      rebalance: Keyword.get(options, :rebalance, :passive),
      wanted: %{},
      active: %{},
      owners: %{},
      failures: 0
    }

    send(self(), :tick)
    {:ok, state}
  end

  @impl true
  def handle_call(:namespace, _, state), do: {:reply, state.namespace, state}
  def handle_call(:status, _, state), do: {:reply, status(state), state}

  def handle_call(:drain, _, state) do
    :atomics.put(state.drain_latch, 1, 1)
    {:reply, :ok, disconnect(state)}
  end

  def handle_call({:declare, owner, key, spec}, _, state) do
    lock_id = Session.id(state.namespace, key)

    if Map.has_key?(state.wanted, lock_id) do
      {:reply, {:error, :conflict}, state}
    else
      owners = Map.put_new_lazy(state.owners, owner, fn -> Process.monitor(owner) end)
      {placement, spec} = Map.pop(spec, :placement, %{group: nil, weight: 1})
      :pg.join(Flock.Groups, Placement.candidates(state.namespace, lock_id), self())
      entry = %{owner: owner, key: key, spec: spec, placement: placement, misses: 0}
      state = %{state | owners: owners, wanted: Map.put(state.wanted, lock_id, entry)}
      {:reply, :ok, state, {:continue, {:claim, lock_id}}}
    end
  end

  def handle_call({:remove, owner, key}, _, state) do
    lock_id = Session.id(state.namespace, key)

    case state.wanted[lock_id] do
      %{owner: ^owner, key: ^key} -> {:reply, :ok, remove(state, lock_id)}
      _ -> {:reply, :ok, state}
    end
  end

  @impl true
  def handle_continue({:claim, lock_id}, state) do
    if status(state) == :ready and is_nil(state.wanted[lock_id].placement.group) do
      targets = Placement.initial_targets(state, lock_id)
      {:noreply, claim(state, lock_id, targets)}
    else
      {:noreply, state}
    end
  end

  defp status(state) do
    cond do
      :atomics.get(state.drain_latch, 1) == 1 -> :draining
      is_nil(state.session) -> :disconnected
      true -> :ready
    end
  end

  @impl true
  def handle_info(:tick, state) do
    state =
      case status(state) do
        :draining ->
          state

        :disconnected ->
          connect(state)

        :ready ->
          case heartbeat(state) do
            {:ok, _} -> state
            _ -> disconnect(state)
          end
      end

    if status(state) == :draining do
      {:noreply, state}
    else
      state = if status(state) == :ready, do: reconcile(state), else: state

      delay = min(5000, state.interval * Integer.pow(2, min(state.failures, 6)))
      Process.send_after(self(), :tick, delay + :rand.uniform(max(1, div(delay, 4))))
      {:noreply, state}
    end
  end

  def handle_info({:announcement, session, channel, payload}, %{session: session} = state) do
    peer = Discovery.peer(state.discovery, channel, payload)

    if peer && peer != node() && peer not in Node.list() &&
         not Map.has_key?(state.connecting, peer) do
      {_, ref} = spawn_monitor(fn -> Node.connect(peer) end)
      {:noreply, put_in(state.connecting[peer], ref)}
    else
      {:noreply, state}
    end
  end

  def handle_info({:EXIT, session, _}, %{session: session} = state),
    do: {:noreply, disconnect(state)}

  def handle_info(
        {:EXIT, worker_supervisor, reason},
        %{worker_supervisor: worker_supervisor} = state
      ),
      do: {:stop, {:supervisor_exit, reason}, state}

  def handle_info({:DOWN, ref, :process, pid, _}, state) do
    cond do
      ref in Map.values(state.connecting) ->
        {:noreply,
         %{
           state
           | connecting:
               Map.reject(state.connecting, fn {_, monitor_ref} -> monitor_ref == ref end)
         }}

      state.owners[pid] == ref ->
        {:noreply, withdraw_owner(state, pid)}

      true ->
        child_down(state, ref)
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  defp withdraw_owner(state, pid) do
    state =
      Enum.reduce(state.wanted, state, fn {lock_id, entry}, current_state ->
        if entry.owner == pid, do: remove(current_state, lock_id), else: current_state
      end)

    %{state | owners: Map.delete(state.owners, pid)}
  end

  defp child_down(state, ref) do
    case Enum.find(state.active, fn {_, worker} -> worker.ref == ref end) do
      nil ->
        {:noreply, state}

      {lock_id, _} ->
        {:noreply, release(%{state | active: Map.delete(state.active, lock_id)}, lock_id)}
    end
  end

  defp heartbeat(%{discovery: {_, peers}} = state) when map_size(peers) == 0,
    do: Session.heartbeat(state.session, state.timeout)

  defp heartbeat(state), do: Discovery.announce(state.session, state.discovery, state.timeout)

  defp connect(state) do
    with {:ok, session} <- Session.start_link(state.connection_options),
         :ok <- handshake(session, state) do
      :pg.join(Flock.Groups, {state.namespace, :ready}, self())
      %{state | session: session, failures: 0}
    else
      _ -> %{state | failures: state.failures + 1}
    end
  end

  defp handshake(session, state) do
    with {:ok, _} <- Session.heartbeat(session, state.timeout),
         :ok <- listen(session, state) do
      :ok
    else
      :error ->
        Process.exit(session, :shutdown)
        :error
    end
  end

  defp listen(_session, %{discovery: {_, peers}}) when map_size(peers) == 0, do: :ok
  defp listen(session, state), do: Discovery.listen(session, state.discovery, state.timeout)

  defp disconnect(%{session: nil} = state), do: state

  defp disconnect(state) do
    :pg.leave(Flock.Groups, {state.namespace, :ready}, self())
    Enum.each(state.active, fn {_, worker} -> stop(state, worker) end)
    Process.exit(state.session, :shutdown)
    %{state | active: %{}, session: nil}
  end

  defp reconcile(state) do
    {targets, move} = Placement.plan(state)
    state = if Map.has_key?(state.active, move), do: relinquish(state, move), else: state
    Enum.reduce(Map.keys(targets), state, &claim(&2, &1, targets))
  end

  defp claim(state, lock_id, targets) do
    entry = state.wanted[lock_id]

    cond do
      status(state) != :ready or not Map.has_key?(targets, lock_id) or
          Map.has_key?(state.active, lock_id) ->
        state

      entry.misses == 0 and targets[lock_id] != node() ->
        put_in(state.wanted[lock_id].misses, 1)

      true ->
        acquire(put_in(state.wanted[lock_id].misses, 0), lock_id, entry)
    end
  end

  defp acquire(state, lock_id, entry) do
    case Session.try_lock(state.session, lock_id, state.timeout) do
      {:ok, true} -> start_child(state, lock_id, entry)
      {:ok, false} -> state
      _ -> disconnect(state)
    end
  end

  defp start_child(state, lock_id, entry) do
    spec = Map.put(entry.spec, :restart, :temporary)

    case DynamicSupervisor.start_child(state.worker_supervisor, spec) do
      {:ok, pid} -> register(state, lock_id, pid, entry.key)
      {:ok, pid, _} -> register(state, lock_id, pid, entry.key)
      _ -> release(state, lock_id)
    end
  end

  defp register(state, lock_id, pid, key) do
    ref = Process.monitor(pid)
    :pg.join(Flock.Groups, {state.namespace, :worker, key}, pid)

    :telemetry.execute([:flock, :child, :start], %{count: 1}, %{
      namespace: state.namespace,
      key: key,
      pid: pid
    })

    put_in(state.active[lock_id], %{ref: ref, pid: pid, key: key})
  end

  defp stop(state, worker) do
    Process.demonitor(worker.ref, [:flush])

    if Process.alive?(state.worker_supervisor),
      do: DynamicSupervisor.terminate_child(state.worker_supervisor, worker.pid)

    :pg.leave(Flock.Groups, {state.namespace, :worker, worker.key}, worker.pid)
  end

  defp remove(state, lock_id) do
    :pg.leave(Flock.Groups, Placement.candidates(state.namespace, lock_id), self())
    relinquish(%{state | wanted: Map.delete(state.wanted, lock_id)}, lock_id)
  end

  defp relinquish(state, lock_id) do
    case Map.pop(state.active, lock_id) do
      {nil, _} ->
        state

      {worker, remaining} ->
        stop(state, worker)
        release(%{state | active: remaining}, lock_id)
    end
  end

  defp release(state, lock_id) do
    case Session.unlock(state.session, lock_id, state.timeout) do
      {:ok, true} -> state
      _ -> disconnect(state)
    end
  end

  @impl true
  def terminate(_, state) do
    disconnect(state)
    if Process.alive?(state.worker_supervisor), do: Supervisor.stop(state.worker_supervisor)
    :ok
  end
end
