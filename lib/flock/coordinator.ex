defmodule Flock.Coordinator do
  @moduledoc false
  use GenServer, shutdown: :infinity
  alias Flock.{Discovery, Groups, Handoff, Metrics, Placement, Session, Transfer}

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
      incoming: %{},
      wanted: %{},
      active: %{},
      owners: %{},
      groups: nil,
      failures: 0
    }

    # The registered name is already ours, so a rejected start never gets here and
    # cannot redirect lookups. Workers may look up siblings from their own init.
    :persistent_term.put({Flock, Keyword.get(options, :name, Flock)}, state.namespace)
    send(self(), :tick)
    {:ok, regroup(state)}
  end

  @impl true
  def handle_call(:metrics, _, state), do: {:reply, Metrics.row(state, status(state)), state}
  def handle_call(:namespace, _, state), do: {:reply, state.namespace, state}
  def handle_call(:status, _, state), do: {:reply, status(state), state}

  def handle_call(:drain, _, state) do
    :atomics.put(state.drain_latch, 1, 1)

    state =
      Enum.reduce(Map.keys(state.active), state, fn lock_id, current ->
        {_, updated} = migrate(current, lock_id, :drain, nil)
        updated
      end)

    {:reply, :ok, disconnect(state)}
  end

  def handle_call({:handoff, key, destination}, _, state) do
    {result, state} = migrate(state, Session.id(state.namespace, key), :manual, destination)
    {:reply, result, state}
  end

  def handle_call({:stage, lock_id, token, snapshot}, _, state) do
    if status(state) == :ready and match?(%{handoff: %{enabled: true}}, state.wanted[lock_id]) and
         not Map.has_key?(state.active, lock_id) and not Map.has_key?(state.incoming, lock_id) do
      Groups.join({state.namespace, :receiving, lock_id}, self())
      Process.send_after(self(), {:expire, lock_id, token}, 30_000)
      offer = %{token: token, snapshot: snapshot, committed: false}
      {:reply, :ok, put_in(state.incoming[lock_id], offer)}
    else
      {:reply, :error, state}
    end
  end

  def handle_call({:declare, owner, key, spec}, _, state) do
    lock_id = Session.id(state.namespace, key)

    if Map.has_key?(state.wanted, lock_id) do
      {:reply, {:error, :conflict}, state}
    else
      owners = Map.put_new_lazy(state.owners, owner, fn -> Process.monitor(owner) end)
      {handoff, spec} = Map.pop(spec, :handoff)
      {placement, spec} = Map.pop(spec, :placement, %{group: nil, weight: 1})
      Groups.join(Placement.candidates(state.namespace, lock_id), self())

      entry = %{
        handoff: handoff,
        owner: owner,
        key: key,
        spec: spec,
        placement: placement,
        misses: 0
      }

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

  # Publish everything this coordinator knows. Joining is idempotent, so this also
  # repairs a scope that restarted halfway through another update.
  defp regroup(state) do
    groups = Groups.monitor()
    if is_nil(groups), do: Groups.retry()
    Groups.join({state.namespace, :metrics}, self())
    if status(state) == :ready, do: Groups.join({state.namespace, :ready}, self())

    for {lock_id, _} <- state.wanted,
        do: Groups.join(Placement.candidates(state.namespace, lock_id), self())

    for {lock_id, _} <- state.incoming,
        do: Groups.join({state.namespace, :receiving, lock_id}, self())

    for {_, worker} <- state.active,
        do: Groups.join({state.namespace, :worker, worker.key}, worker.pid)

    %{state | groups: groups}
  end

  @impl true
  def handle_info({:commit, lock_id, token}, state) do
    case state.incoming[lock_id] do
      %{token: ^token} ->
        state = put_in(state.incoming[lock_id].committed, true)
        {:noreply, claim(state, lock_id, %{lock_id => node()})}

      _ ->
        {:noreply, state}
    end
  end

  # The deadline covers committed offers too. Peers defer to this reservation, so
  # it must end even when the worker cannot start here.
  def handle_info({:expire, lock_id, token}, state) do
    if match?(%{token: ^token}, state.incoming[lock_id]) do
      {:noreply, clear_snapshot(state, lock_id)}
    else
      {:noreply, state}
    end
  end

  def handle_info({:checkpoint, lock_id, pid}, state) do
    if match?(%{pid: ^pid}, state.active[lock_id]) do
      entry = state.wanted[lock_id]

      checkpoint(state, pid, entry)
      schedule_checkpoint(entry, lock_id, pid)
    end

    {:noreply, state}
  end

  # The timer retries on its own. A round that finds the scope back need not wait.
  def handle_info(:tick, state) do
    state = if is_nil(state.groups) && Process.whereis(Groups), do: regroup(state), else: state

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

      Metrics.sample(state, status(state))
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

  def handle_info({:DOWN, ref, _, _, _}, %{groups: ref} = state),
    do: {:noreply, regroup(%{state | groups: nil})}

  def handle_info(:regroup, %{groups: nil} = state), do: {:noreply, regroup(state)}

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
        Metrics.emit(state, [:child, :stop], %{reason: :exit})
        {:noreply, release(%{state | active: Map.delete(state.active, lock_id)}, lock_id)}
    end
  end

  defp heartbeat(%{discovery: {_, peers}} = state) when map_size(peers) == 0,
    do: Session.heartbeat(state.session, state.timeout)

  defp heartbeat(state), do: Discovery.announce(state.session, state.discovery, state.timeout)

  defp connect(state) do
    with {:ok, session} <- Session.start_link(state.connection_options),
         :ok <- handshake(session, state) do
      Groups.join({state.namespace, :ready}, self())
      Metrics.emit(state, [:session, :change], %{status: :ready})
      %{state | session: session, failures: 0}
    else
      _ ->
        Metrics.emit(state, [:session, :change], %{status: :failed})
        %{state | failures: state.failures + 1}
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
    Groups.leave({state.namespace, :ready}, self())
    Enum.each(state.active, fn {_, worker} -> stop(state, worker) end)
    Process.exit(state.session, :shutdown)
    state = Enum.reduce(Map.keys(state.incoming), state, &clear_snapshot(&2, &1))
    state = %{state | active: %{}, session: nil}
    Metrics.emit(state, [:session, :change], %{status: status(state)})
    Metrics.sample(state, status(state))
    state
  end

  defp reconcile(state) do
    {targets, move} = Placement.plan(state)

    state =
      case move do
        {lock_id, destination} -> elem(migrate(state, lock_id, :rebalance, destination), 1)
        nil -> state
      end

    Enum.reduce(Map.keys(targets), state, &claim(&2, &1, targets))
  end

  defp migrate(state, lock_id, reason, destination) do
    case {state.active[lock_id], state.wanted[lock_id]} do
      {%{pid: pid}, %{handoff: %{enabled: true}} = entry} ->
        result =
          Metrics.timed(state, [:handoff, :transfer], %{reason: reason}, fn ->
            Transfer.prepare(state.namespace, lock_id, pid, entry, reason, destination)
          end)

        case result do
          {:ok, target, token} ->
            state = relinquish(state, lock_id)
            send(target, {:commit, lock_id, token})
            {:ok, state}

          error ->
            {error, state}
        end

      {%{}, _} when reason == :rebalance ->
        {:ok, relinquish(state, lock_id)}

      _ ->
        {{:error, :unavailable}, state}
    end
  end

  defp clear_snapshot(state, lock_id) do
    if Map.has_key?(state.incoming, lock_id) do
      Groups.leave({state.namespace, :receiving, lock_id}, self())
    end

    %{state | incoming: Map.delete(state.incoming, lock_id)}
  end

  defp claim(state, lock_id, targets) do
    entry = state.wanted[lock_id]

    cond do
      status(state) != :ready or not Map.has_key?(targets, lock_id) or
          Map.has_key?(state.active, lock_id) ->
        state

      waiting_for_transfer?(state, lock_id, entry) ->
        state

      entry.misses == 0 and targets[lock_id] != node() ->
        put_in(state.wanted[lock_id].misses, 1)

      true ->
        acquire(put_in(state.wanted[lock_id].misses, 0), lock_id, entry)
    end
  end

  defp waiting_for_transfer?(state, lock_id, %{handoff: %{enabled: true}}) do
    case state.incoming[lock_id] do
      nil -> Groups.members({state.namespace, :receiving, lock_id}) != []
      offer -> not offer.committed
    end
  end

  defp waiting_for_transfer?(_, _, _), do: false

  defp acquire(state, lock_id, entry) do
    result =
      Metrics.timed(state, [:lock, :attempt], %{}, fn ->
        Session.try_lock(state.session, lock_id, state.timeout)
      end)

    case result do
      {:ok, true} -> start_child(state, lock_id, entry)
      {:ok, false} -> clear_snapshot(state, lock_id)
      _ -> disconnect(state)
    end
  end

  defp start_child(state, lock_id, entry) do
    snapshot =
      case state.incoming[lock_id] do
        %{snapshot: snapshot} -> {:ok, snapshot}
        nil -> Handoff.load(state.namespace, entry)
      end

    spec = Map.put(entry.spec, :restart, :temporary)

    with true <- snapshot == :not_found or match?({:ok, _}, snapshot),
         result when elem(result, 0) == :ok <-
           DynamicSupervisor.start_child(state.worker_supervisor, spec) do
      pid = elem(result, 1)

      if snapshot == :not_found or restore(state, pid, entry, elem(snapshot, 1)) == :ok do
        schedule_checkpoint(entry, lock_id, pid)
        register(clear_snapshot(state, lock_id), lock_id, pid, entry.key)
      else
        # Retrying the same snapshot would fail again. Fall back to the checkpoint.
        DynamicSupervisor.terminate_child(state.worker_supervisor, pid)
        release(clear_snapshot(state, lock_id), lock_id)
      end
    else
      _ ->
        Metrics.emit(state, [:child, :failure], %{reason: :startup})
        release(state, lock_id)
    end
  end

  defp restore(state, pid, entry, snapshot) do
    Metrics.timed(state, [:handoff, :restore], %{}, fn ->
      Handoff.restore(pid, entry, snapshot)
    end)
  end

  defp checkpoint(state, pid, entry) do
    Metrics.timed(state, [:checkpoint, :save], %{}, fn ->
      with {:ok, snapshot} <- Handoff.capture(pid, entry, :checkpoint, nil) do
        Handoff.save(state.namespace, entry, snapshot)
      end
    end)
  end

  defp schedule_checkpoint(%{handoff: %{interval: interval}}, lock_id, pid)
       when is_integer(interval),
       do: Process.send_after(self(), {:checkpoint, lock_id, pid}, interval)

  defp schedule_checkpoint(_, _, _), do: :ok

  defp register(state, lock_id, pid, key) do
    ref = Process.monitor(pid)
    Groups.join({state.namespace, :worker, key}, pid)

    Metrics.emit(state, [:child, :start], %{
      key: key,
      pid: pid
    })

    put_in(state.active[lock_id], %{ref: ref, pid: pid, key: key})
  end

  defp stop(state, worker) do
    Process.demonitor(worker.ref, [:flush])

    if Process.alive?(state.worker_supervisor),
      do: DynamicSupervisor.terminate_child(state.worker_supervisor, worker.pid)

    Groups.leave({state.namespace, :worker, worker.key}, worker.pid)
    Metrics.emit(state, [:child, :stop], %{reason: :shutdown})
  end

  defp remove(state, lock_id) do
    Groups.leave(Placement.candidates(state.namespace, lock_id), self())
    state = clear_snapshot(state, lock_id)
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
