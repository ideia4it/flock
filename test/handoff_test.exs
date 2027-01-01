defmodule Flock.HandoffTest do
  use ExUnit.Case
  import FlockLab
  alias Flock.Handoff.Context
  alias FlockLab.{MemoryStore, Resumable, Worker}

  @behaviour Flock.Checkpoint
  @behaviour Flock.Handoff

  setup do
    start_supervised!(%{
      id: MemoryStore,
      start: {Agent, :start_link, [&Map.new/0, [name: MemoryStore]]}
    })

    start_supervised!({Flock, repo: FlockLab, interval: 20})
    :ok
  end

  defp worker do
    start_supervised!(
      Flock.singleton({Resumable, self()},
        handoff: true,
        key: :video,
        version: 2,
        handoff_timeout: 80,
        checkpoint: [interval: 30, adapter: MemoryStore]
      )
    )

    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    Flock.whereis(:video)
  end

  test "a periodic checkpoint restores the last saved offset after a crash" do
    original = worker()
    :ok = GenServer.call(original, {:set, 42, false})
    assert eventually(fn -> match?({:ok, {_, 42}}, MemoryStore.load({FlockLab, :video})) end)

    assert_receive {:snapshot, ^original,
                    %Context{reason: :checkpoint, destination: nil, version: 2}}

    Process.exit(original, :kill)
    assert_receive {:restore, recovered, %Context{reason: :checkpoint, version: 2}, 42}, 500
    assert eventually(fn -> Flock.whereis(:video) == recovered end)
    assert GenServer.call(recovered, :read) == 42
    assert {:error, :unavailable} = Flock.handoff(:video, :missing)
    assert :ok = Flock.drain()
    assert {:ok, {%Context{reason: :drain}, 42}} = MemoryStore.load({FlockLab, :video})
    refute Process.alive?(recovered)
    send(Flock, {:checkpoint, 0, original})
    assert Flock.status() == :draining
  end

  test "a deferred drain stops at the deadline" do
    pid = worker()
    :ok = GenServer.call(pid, {:set, 42, true})
    assert_receive {:snapshot, ^pid, %Context{reason: :checkpoint}}, 300
    assert :ok = Flock.drain()
    assert_receive {:snapshot, ^pid, %Context{reason: :drain, deadline: 80}}

    assert_receive {:snapshot, ^pid, %Context{reason: :drain, deadline: remaining}}
                   when remaining < 80

    refute Process.alive?(pid)
  end

  test "unreadable snapshots never publish a fresh worker" do
    coordinator = Process.whereis(Flock)
    MemoryStore.save({FlockLab, :video}, {%Context{version: 1}, :invalid})

    start_supervised!(
      Flock.singleton({Resumable, self()}, key: :video, checkpoint: [adapter: MemoryStore])
    )

    assert_receive {:restore, pid, %Context{version: 1}, :invalid}, 500
    assert eventually(fn -> not Process.alive?(pid) end)
    refute Flock.whereis(:video)
    assert Process.whereis(Flock) == coordinator
  end

  test "invalid settings and adapter failures are bounded" do
    assert_raise ArgumentError, fn -> Flock.singleton(Resumable, handoff: true, version: 0) end
    assert :error = Flock.Checkpoint.run(fn -> raise "offline" end, 100)

    assert :error =
             Flock.Checkpoint.run(
               fn ->
                 receive do
                   :never -> :ok
                 end
               end,
               10
             )

    assert :error = Flock.Handoff.restore(self(), %{}, :bad)
  end

  test "a dead worker cannot block a snapshot or suspend its successor" do
    pid = worker()
    entry = :sys.get_state(Flock).wanted[Flock.Session.id(FlockLab, :video)]
    monitor = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}, 500
    assert :error = Flock.Handoff.capture(pid, entry, :manual, node())
  end

  test "expired offers unblock admission and late commits cannot replace a worker" do
    lock_id = Flock.Session.id(FlockLab, :video)
    {:ok, admin} = Postgrex.start_link(config())
    Postgrex.query!(admin, "SELECT pg_advisory_lock($1)", [lock_id])
    start_supervised!(Flock.singleton({Resumable, self()}, key: :video, handoff: true))
    token = make_ref()
    offer = {:stage, lock_id, token, {%Context{reason: :manual}, 55}}
    assert :ok = GenServer.call(Flock, offer)
    assert :error = GenServer.call(Flock, offer)
    Postgrex.query!(admin, "SELECT pg_advisory_unlock($1)", [lock_id])
    GenServer.stop(admin)
    send(Flock, :tick)
    assert :ready = Flock.status()
    refute Flock.whereis(:video)
    send(Flock, {:expire, lock_id, make_ref()})
    send(Flock, {:expire, lock_id, token})
    send(Flock, {:commit, lock_id, token})
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    assert GenServer.call(Flock.whereis(:video), :read) == 0
  end

  # A worker whose next start returns whatever the switch holds.
  def start_unreliable(parent, switch) do
    send(parent, {:attempt, switch})
    with :ok <- Agent.get(switch, & &1), do: Resumable.start_link(parent)
  end

  @impl Flock.Handoff
  defdelegate handoff(state, context), to: Resumable
  @impl Flock.Handoff
  defdelegate restore(data, state, context), to: Resumable

  defp offer_to_failing_worker do
    switch = start_supervised!({Agent, fn -> {:error, :offline} end})
    lock_id = Flock.Session.id(FlockLab, :video)
    {:ok, admin} = Postgrex.start_link(config())
    Postgrex.query!(admin, "SELECT pg_advisory_lock($1)", [lock_id])

    child = %{id: :unreliable, start: {__MODULE__, :start_unreliable, [self(), switch]}}
    start_supervised!(Flock.singleton(child, key: :video, handoff: true))
    token = make_ref()
    snapshot = {%Context{reason: :manual, version: 1}, 55}
    assert :ok = GenServer.call(Flock, {:stage, lock_id, token, snapshot})
    Postgrex.query!(admin, "SELECT pg_advisory_unlock($1)", [lock_id])
    GenServer.stop(admin)
    send(Flock, {:commit, lock_id, token})
    assert_receive {:attempt, ^switch}, 500
    {switch, lock_id, token}
  end

  test "a transferred snapshot survives a failed start and reaches the next attempt" do
    {switch, _, _} = offer_to_failing_worker()
    Agent.update(switch, fn _ -> :ok end)
    assert_receive {:restore, pid, %Context{reason: :manual}, 55}, 500
    assert eventually(fn -> Flock.whereis(:video) == pid end)
    assert GenServer.call(pid, :read) == 55
  end

  test "a node that cannot start the worker stops reserving it at the deadline" do
    {_, lock_id, token} = offer_to_failing_worker()
    group = {FlockLab, :receiving, lock_id}
    assert :pg.get_members(Flock.Groups, group) == [Process.whereis(Flock)]
    send(Flock, {:expire, lock_id, token})
    assert :ready = Flock.status()
    assert :pg.get_members(Flock.Groups, group) == []
  end

  defp start_candidate(server) do
    options = [name: server, namespace: "rejected", connection: config(), interval: 5_000]
    start_supervised!({Flock, options}, id: server)
    assert :ready = Flock.status(server)
    options = [flock: server, key: :video, handoff: true, checkpoint: [adapter: MemoryStore]]
    start_supervised!(Flock.singleton({Resumable, self()}, options))
    assert :ready = Flock.status(server)
  end

  test "a rejected committed snapshot cannot strand a key with a valid checkpoint" do
    lock_id = Flock.Session.id("rejected", :video)
    checkpoint = {%Context{reason: :checkpoint, key: :video, version: 1}, 42}
    assert :ok = MemoryStore.save({"rejected", :video}, checkpoint)
    probe = start_supervised!({Flock.Session, config()})
    assert {:ok, true} = Flock.Session.try_lock(probe, lock_id, 500)
    start_candidate(Receiver)

    token = make_ref()
    snapshot = {%Context{reason: :manual, key: :video, version: 1}, :invalid}
    assert :ok = GenServer.call(Receiver, {:stage, lock_id, token, snapshot})
    start_candidate(Standby)
    assert Flock.whereis(:video, Standby) == nil

    assert {:ok, true} = Flock.Session.unlock(probe, lock_id, 500)
    send(Receiver, {:commit, lock_id, token})
    assert :ready = Flock.status(Receiver)
    assert_receive {:restore, rejected, %Context{reason: :manual}, :invalid}, 500
    assert eventually(fn -> not Process.alive?(rejected) end)
    assert Flock.whereis(:video, Receiver) == nil

    # The rejected restore released the real database lock.
    assert eventually(fn -> Flock.Session.try_lock(probe, lock_id, 500) == {:ok, true} end)
    assert {:ok, true} = Flock.Session.unlock(probe, lock_id, 500)

    # Deliver the original offer's expiry and advance one reconciliation round.
    send(Receiver, {:expire, lock_id, token})
    assert :ready = Flock.status(Receiver)
    send(Standby, :tick)
    assert :ready = Flock.status(Standby)
    assert eventually(fn -> is_pid(Flock.whereis(:video, Standby)) end)
    assert GenServer.call(Flock.whereis(:video, Standby), :read) == 42
  end

  test "a snapshot is restored only once the coordinator can see it rejected" do
    lock_id = Flock.Session.id(FlockLab, :rejected)
    probe = start_supervised!({Flock.Session, config()})
    assert {:ok, true} = Flock.Session.try_lock(probe, lock_id, 500)
    start_supervised!(Flock.singleton({Resumable, self()}, key: :rejected, handoff: true))
    token = make_ref()
    snapshot = {%Context{reason: :manual, key: :rejected, version: 1}, :invalid}
    assert :ok = GenServer.call(Flock, {:stage, lock_id, token, snapshot})
    assert {:ok, true} = Flock.Session.unlock(probe, lock_id, 500)

    # Pause the coordinator between the start of the runner and its next step.
    coordinator = Process.whereis(Flock)
    supervisor = :sys.get_state(coordinator).worker_supervisor
    :ok = :sys.suspend(supervisor)
    send(coordinator, {:commit, lock_id, token})

    assert eventually(fn ->
             Process.info(supervisor, :message_queue_len) == {:message_queue_len, 1}
           end)

    true = :erlang.suspend_process(coordinator)
    :ok = :sys.resume(supervisor)
    refute_receive {:restore, _, _, _}, 50
    true = :erlang.resume_process(coordinator)

    # One rejection is enough to give up the snapshot and start without it.
    assert_receive {:restore, rejected, %Context{reason: :manual}, :invalid}, 500
    assert eventually(fn -> is_pid(Flock.whereis(:rejected)) end)
    assert Flock.whereis(:rejected) != rejected
    refute_received {:restore, _, _, _}
  end

  @tag capture_log: true
  test "a pending transfer keeps its reservation across a process-group crash" do
    child = %{id: :never, start: {Function, :identity, [:ignore]}}
    lock_id = Flock.Session.id(FlockLab, :moving)
    probe = start_supervised!({Flock.Session, config()})
    assert {:ok, true} = Flock.Session.try_lock(probe, lock_id, 500)
    start_supervised!(Flock.singleton(child, key: :moving, handoff: true))
    assert :ok = GenServer.call(Flock, {:stage, lock_id, make_ref(), :snapshot})
    scope = Process.whereis(Flock.Groups)
    Process.exit(scope, :kill)
    assert eventually(fn -> Process.whereis(Flock.Groups) not in [nil, scope] end)
    group = {FlockLab, :receiving, lock_id}
    assert eventually(fn -> :pg.get_members(Flock.Groups, group) == [Process.whereis(Flock)] end)
  end

  # These workers snapshot `{test, action}`, so each test controls its own save.
  @impl Flock.Checkpoint
  def save(_, {_, {test, action}}) do
    send(test, {:saving, self()})
    if action == :crash, do: Process.exit(self(), :kill)

    receive do
      :finish -> :ok
    end
  end

  @impl Flock.Checkpoint
  def load({_, :offline}), do: {:error, :offline}

  def load({_, {:slow, test}}) do
    send(test, {:loading, self()})

    receive do
      :finish -> :not_found
    end
  end

  def load(_), do: :not_found

  defp checkpointed(action) do
    checkpoint = [adapter: __MODULE__, interval: 20]
    options = [key: :saved, handoff_timeout: 1_500, checkpoint: checkpoint]
    start_supervised!(Flock.singleton({Resumable, self()}, options))
    assert eventually(fn -> is_pid(Flock.whereis(:saved)) end)
    worker = Flock.whereis(:saved)
    :ok = GenServer.call(worker, {:set, {self(), action}, false})
    assert_receive {:saving, saver}, 500
    {worker, saver}
  end

  @tag capture_log: true
  test "a checkpoint read that outlives its coordinator cannot start a worker" do
    key = {:slow, self()}
    options = [key: key, handoff_timeout: 1_500, checkpoint: [adapter: __MODULE__]]
    start_supervised!(Flock.singleton({Worker, self()}, options))
    assert_receive {:loading, outdated}, 500
    [%{runner: runner}] = Map.values(:sys.get_state(Flock).active)
    monitor = Process.monitor(runner)
    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:loading, current}, 750
    send(current, :finish)
    assert_receive {:started, replacement}, 500
    assert eventually(fn -> Flock.whereis(key) == replacement end)

    send(outdated, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^runner, _}, 500
    assert :pong = GenServer.call(replacement, :ping)
    refute_received {:started, _}
  end

  @tag capture_log: true
  test "a slow checkpoint store cannot keep a worker alive after revocation" do
    {worker, saver} = checkpointed(:wait)
    monitor = Process.monitor(worker)
    Process.exit(:sys.get_state(Flock).session, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 300
    assert Process.alive?(saver)
    send(saver, :finish)
    assert eventually(fn -> Flock.whereis(:saved) not in [nil, worker] end)
  end

  @tag capture_log: true
  test "a slow checkpoint store cannot keep a worker alive without its coordinator" do
    {worker, saver} = checkpointed(:wait)
    monitor = Process.monitor(worker)
    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 300
    send(saver, :finish)
  end

  def forward(event, _, metadata, recipient), do: send(recipient, {event, metadata})

  defp observe(event) do
    handler = make_ref()
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
  end

  test "a checkpoint store that dies reports an error and leaves the worker running" do
    {worker, _} = checkpointed(:crash)
    event = [:flock, :checkpoint, :save]
    observe(event)
    # Two rounds show that the timer survives a failed save.
    for _ <- 1..2, do: assert_receive({^event, %{result: :error}}, 500)
    assert GenServer.call(worker, :read) == {self(), :crash}
    assert Flock.whereis(:saved) == worker
  end

  test "a checkpoint store that cannot be read never permits a clean start" do
    event = [:flock, :child, :failure]
    observe(event)
    options = [key: :offline, checkpoint: [adapter: __MODULE__]]
    start_supervised!(Flock.singleton({Worker, self()}, options))
    for _ <- 1..2, do: assert_receive({^event, %{reason: :startup}}, 500)
    refute_received {:started, _}
    assert Flock.whereis(:offline) == nil
  end

  test "a handoff requested as its worker crashes is still answered" do
    start_supervised!(Flock.singleton({Resumable, self()}, key: :crashing, handoff: true))
    assert eventually(fn -> is_pid(Flock.whereis(:crashing)) end)
    worker = Flock.whereis(:crashing)
    {:parent, runner} = Process.info(worker, :parent)
    :ok = :sys.suspend(runner)
    monitor = Process.monitor(worker)
    Process.exit(worker, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :killed}, 500
    request = Task.async(fn -> Flock.handoff(:crashing, :elsewhere) end)

    assert eventually(fn ->
             Process.info(runner, :message_queue_len) >= {:message_queue_len, 2}
           end)

    :ok = :sys.resume(runner)
    assert {:error, :unavailable} = Task.await(request, 500)
    assert eventually(fn -> Flock.whereis(:crashing) not in [nil, worker] end)
  end
end
