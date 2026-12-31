defmodule Flock.Coordinator do
  @moduledoc false
  # Decides who may run: owns the session, its locks and admission. Application
  # code runs in a `Flock.Runner` per worker, so a blocked callback can never
  # delay the reaction to a lost session.
  use GenServer, shutdown: :infinity
  alias Flock.{Discovery, Groups, Metrics, Placement, Runner, Session}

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
      # A revoked session accepts no work and stays open until its workers stop.
      revoked: false,
      draining: [],
      # Locks of drained workers that await the next shared release.
      released: [],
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

  def handle_call(:drain, from, state) do
    first? = status(state) != :draining
    :atomics.put(state.drain_latch, 1, 1)
    state = %{state | draining: [from | state.draining]}
    {:noreply, settle(if first?, do: begin_drain(state), else: state)}
  end

  def handle_call({:handoff, key, destination}, from, state) do
    lock_id = Session.id(state.namespace, key)

    case state.active[lock_id] do
      %{moving: nil, stopping: false, entry: %{handoff: %{enabled: true}}} ->
        {:noreply, move(state, lock_id, :manual, destination, from)}

      _ ->
        {:reply, {:error, :unavailable}, state}
    end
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

  # The reply waits for the worker and its lock, without holding up other keys.
  def handle_call({:remove, owner, key}, from, state) do
    lock_id = Session.id(state.namespace, key)

    case state.wanted[lock_id] do
      %{owner: ^owner, key: ^key} -> await_removal(withdraw(state, lock_id), lock_id, from)
      _ -> {:reply, :ok, state}
    end
  end

  defp await_removal(%{active: active} = state, lock_id, from)
       when is_map_key(active, lock_id),
       do: {:noreply, update_in(state.active[lock_id].removers, &[from | &1])}

  defp await_removal(state, _, _), do: {:reply, :ok, state}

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
      is_nil(state.session) or state.revoked -> :disconnected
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

    for {_, %{pid: pid, entry: entry}} <- state.active,
        is_pid(pid),
        do: Groups.join({state.namespace, :worker, entry.key}, pid)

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

  def handle_info({:started, lock_id, runner, pid}, state) do
    case state.active[lock_id] do
      %{runner: ^runner, stopping: false} = worker ->
        Groups.join({state.namespace, :worker, worker.entry.key}, pid)
        Metrics.emit(state, [:child, :start], %{key: worker.entry.key, pid: pid})
        {:noreply, put_in(clear_snapshot(state, lock_id).active[lock_id].pid, pid)}

      # Never publish a worker that is already being stopped.
      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:kept, lock_id, runner, result}, state) do
    case state.active[lock_id] do
      %{runner: ^runner, moving: {_, from}} ->
        if from, do: GenServer.reply(from, result)
        {:noreply, put_in(state.active[lock_id].moving, nil)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info(:release, %{released: lock_ids} = state) do
    state = %{state | released: []}
    {:noreply, if(lock_ids == [], do: state, else: unlock(state, lock_ids))}
  end

  # The timer retries on its own. A round that finds the scope back need not wait.
  def handle_info(:tick, state) do
    state = if is_nil(state.groups) && Process.whereis(Groups), do: regroup(state), else: state

    state = check_session(state)

    if status(state) == :draining and is_nil(state.session) do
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
    do: {:noreply, revoke(state)}

  def handle_info(
        {:EXIT, worker_supervisor, reason},
        %{worker_supervisor: worker_supervisor} = state
      ),
      do: {:stop, {:supervisor_exit, reason}, state}

  def handle_info({:DOWN, ref, _, _, _}, %{groups: ref} = state),
    do: {:noreply, regroup(%{state | groups: nil})}

  def handle_info(:regroup, %{groups: nil} = state), do: {:noreply, regroup(state)}

  def handle_info({{:runner_down, lock_id}, ref, _, _, reason}, state) do
    %{ref: ^ref} = worker = Map.fetch!(state.active, lock_id)
    {:noreply, finish(state, lock_id, worker, outcome(worker, reason))}
  end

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
        {:noreply, state}
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  defp withdraw_owner(state, pid) do
    state =
      Enum.reduce(state.wanted, state, fn {lock_id, entry}, current_state ->
        if entry.owner == pid, do: withdraw(current_state, lock_id), else: current_state
      end)

    %{state | owners: Map.delete(state.owners, pid)}
  end

  defp outcome(_, {:shutdown, outcome}), do: outcome

  # A runner that died without reporting may leave its worker behind. Make sure
  # it is gone before anyone else can take the lock.
  defp outcome(worker, _) do
    Runner.abort([worker.runner])
    :exited
  end

  # Every worker ends here, after its process is gone.
  defp finish(state, lock_id, worker, outcome) do
    if worker.pid, do: Groups.leave({state.namespace, :worker, worker.entry.key}, worker.pid)
    report(state, worker, outcome)
    state = %{state | active: Map.delete(state.active, lock_id)}

    # Retrying a rejected snapshot would fail again. Fall back to the checkpoint.
    state = if outcome == :restore, do: clear_snapshot(state, lock_id), else: state
    state = release(state, lock_id, worker, outcome)

    # The destination claims on this message, so our lock must be gone first.
    with {:moved, target, token} <- outcome, do: send(target, {:commit, lock_id, token})
    Enum.each(worker.removers, &GenServer.reply(&1, :ok))
    with {_, from} when not is_nil(from) <- worker.moving, do: reply_move(from, outcome)
    settle(state)
  end

  defp report(state, %{pid: nil}, outcome) when outcome in [:startup, :exited],
    do: Metrics.emit(state, [:child, :failure], %{reason: :startup})

  defp report(_, %{pid: nil}, _), do: :ok
  defp report(state, _, :exited), do: Metrics.emit(state, [:child, :stop], %{reason: :exit})
  defp report(state, _, _), do: Metrics.emit(state, [:child, :stop], %{reason: :shutdown})

  defp reply_move(from, {:moved, _, _}), do: GenServer.reply(from, :ok)
  defp reply_move(from, _), do: GenServer.reply(from, {:error, :unavailable})

  defp check_session(%{revoked: true} = state), do: state

  defp check_session(%{session: nil} = state),
    do: if(status(state) == :draining, do: state, else: connect(state))

  # A drain can take long, so its session still needs a heartbeat.
  defp check_session(state) do
    case heartbeat(state) do
      {:ok, _} -> state
      _ -> revoke(state)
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

  defp revoke(%{revoked: true} = state), do: state

  # The locks are gone or uncertain. Stop every worker at once, without waiting
  # for any of them. A worker that has not started yet cannot answer and was never
  # visible, so it is killed.
  defp revoke(state) do
    state = close_admission(%{state | revoked: true})
    {starting, running} = Enum.split_with(state.active, fn {_, worker} -> is_nil(worker.pid) end)
    state = Enum.reduce(running, state, fn {lock_id, _}, current -> stop(current, lock_id) end)
    Runner.abort(Enum.map(starting, fn {_, worker} -> worker.runner end))

    starting
    |> Enum.reduce(state, fn {lock_id, worker}, current ->
      Process.demonitor(worker.ref, [:flush])
      finish(current, lock_id, worker, :aborted)
    end)
    |> settle()
  end

  defp begin_drain(state) do
    state = close_admission(state)

    Enum.reduce(state.active, state, fn
      {lock_id, %{stopping: false, entry: %{handoff: %{enabled: true}}} = worker}, current ->
        {_, from} = worker.moving || {nil, nil}
        put_in(move(current, lock_id, :drain, nil, from).active[lock_id].stopping, true)

      {lock_id, _}, current ->
        stop(current, lock_id)
    end)
  end

  defp close_admission(%{session: nil} = state), do: state

  defp close_admission(state) do
    Groups.leave({state.namespace, :ready}, self())
    Metrics.emit(state, [:session, :change], %{status: status(state)})
    Enum.reduce(Map.keys(state.incoming), state, &clear_snapshot(&2, &1))
  end

  # The session outlives its workers. Closing it earlier would hand their locks to
  # another node while they are still shutting down.
  defp settle(%{active: active} = state) when map_size(active) > 0, do: state

  defp settle(state),
    do: if(state.revoked or status(state) == :draining, do: close(state), else: state)

  defp close(state) do
    if state.session, do: Process.exit(state.session, :shutdown)
    Enum.each(state.draining, &GenServer.reply(&1, :ok))
    state = %{state | session: nil, revoked: false, draining: [], released: []}
    Metrics.sample(state, status(state))
    state
  end

  defp reconcile(state) do
    {targets, move} = Placement.plan(state)
    state = rebalance(state, move)
    Enum.reduce(Map.keys(targets), state, &claim(&2, &1, targets))
  end

  defp rebalance(state, {lock_id, destination}) do
    settled? = Enum.all?(state.active, fn {_, worker} -> settled?(worker) end)

    case state.active[lock_id] do
      %{entry: %{handoff: %{enabled: true}}} when settled? ->
        move(state, lock_id, :rebalance, destination, nil)

      %{} when settled? ->
        stop(state, lock_id)

      _ ->
        state
    end
  end

  defp rebalance(state, nil), do: state

  defp settled?(worker), do: is_pid(worker.pid) and is_nil(worker.moving) and not worker.stopping

  defp move(state, lock_id, reason, destination, from) do
    Runner.move(state.active[lock_id].runner, reason, destination)
    put_in(state.active[lock_id].moving, {reason, from})
  end

  defp stop(state, lock_id) do
    Runner.stop(state.active[lock_id].runner)
    put_in(state.active[lock_id].stopping, true)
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
      {:ok, true} -> start_runner(state, lock_id, entry)
      {:ok, false} -> clear_snapshot(state, lock_id)
      _ -> revoke(state)
    end
  end

  defp start_runner(state, lock_id, entry) do
    offer = state.incoming[lock_id]

    {:ok, runner} =
      Runner.start(state.worker_supervisor, %{
        coordinator: self(),
        namespace: state.namespace,
        lock_id: lock_id,
        entry: entry,
        snapshot: offer && offer.snapshot
      })

    put_in(state.active[lock_id], %{
      runner: runner,
      ref: Process.monitor(runner, tag: {:runner_down, lock_id}),
      # Set once the worker is ready to be published.
      pid: nil,
      entry: entry,
      stopping: false,
      moving: nil,
      removers: []
    })
  end

  defp withdraw(state, lock_id) do
    Groups.leave(Placement.candidates(state.namespace, lock_id), self())
    state = clear_snapshot(state, lock_id)
    state = %{state | wanted: Map.delete(state.wanted, lock_id)}
    if Map.has_key?(state.active, lock_id), do: stop(state, lock_id), else: state
  end

  # Workers that stop together during a drain share one round trip, and a slow one
  # does not hold back the locks of the others. Nobody waits for these locks yet.
  defp release(state, lock_id, %{removers: []}, :stopped) do
    if status(state) == :draining do
      if state.released == [], do: send(self(), :release)
      %{state | released: [lock_id | state.released]}
    else
      unlock(state, [lock_id])
    end
  end

  defp release(state, lock_id, _, _), do: unlock(state, [lock_id])

  # Closing a revoked session releases whatever it still holds.
  defp unlock(%{revoked: true} = state, _), do: state

  defp unlock(state, lock_ids) do
    case Session.unlock_all(state.session, lock_ids, state.timeout) do
      {:ok, true} -> state
      _ -> revoke(state)
    end
  end

  @impl true
  def terminate(_, state) do
    pending = for {lock_id, %{stopping: false}} <- state.active, do: lock_id
    state = pending |> Enum.reduce(state, &stop(&2, &1)) |> await_workers()
    close(state)
    if Process.alive?(state.worker_supervisor), do: Supervisor.stop(state.worker_supervisor)
    :ok
  end

  # Losing the session here must still abort a blocked init.
  defp await_workers(%{active: active} = state) when map_size(active) == 0, do: state

  defp await_workers(%{session: session} = state) do
    receive do
      {{:runner_down, _}, _, _, _, _} = message ->
        {:noreply, state} = handle_info(message, state)
        await_workers(state)

      {:EXIT, ^session, _} ->
        await_workers(revoke(state))
    end
  end
end
