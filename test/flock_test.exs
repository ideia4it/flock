defmodule FlockTest do
  use ExUnit.Case

  import ExUnit.CaptureLog
  import FlockLab
  alias Flock.DynamicSupervisor, as: PoolAPI
  alias FlockLab.PreferRemote
  alias FlockLab.Worker

  setup context do
    options =
      Keyword.merge(
        [repo: FlockLab, namespace: "test", interval: 25],
        Map.get(context, :options, [])
      )

    root = start_supervised!({Flock, options})
    %{root: root}
  end

  test "a crash restarts the child but a drain prevents resurrection" do
    start_supervised!(Flock.singleton({Worker, self()}, key: :leader))
    assert_receive {:started, first}, 750
    assert eventually(fn -> Flock.whereis(:leader) == first end)
    assert GenServer.call(Flock.via(:leader), :ping) == :pong
    Process.exit(first, :kill)
    assert_receive {:started, second}, 750
    refute second == first
    ref = Process.monitor(second)
    assert :ok = Flock.drain()
    assert_receive {:DOWN, ^ref, :process, ^second, _}
    assert :ok = Flock.drain()
    assert :draining = Flock.status()
  end

  test "concurrent requests share one PID" do
    start_supervised!({Flock.DynamicSupervisor, name: Pool})
    spec = {Worker, self()}

    results =
      1..100
      |> Task.async_stream(fn _ -> Flock.DynamicSupervisor.ensure_child(Pool, spec, key: :k) end)
      |> Enum.uniq()

    assert [{:ok, {:ok, pid}}] = results
    assert_receive {:started, ^pid}
    assert :ok = Flock.DynamicSupervisor.terminate_child(Pool, :k)
    assert nil == Flock.whereis(:k)
  end

  test "pool conflicts are explicit and removal is idempotent" do
    start_supervised!({PoolAPI, name: Pool})
    start_supervised!({PoolAPI, name: Other})
    assert {:ok, pid} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :key)
    assert {:error, :conflict} = PoolAPI.ensure_child(Pool, {Worker, nil}, key: :key)
    assert {:error, :conflict} = PoolAPI.ensure_child(Other, {Worker, self()}, key: :key)
    assert :ok = PoolAPI.terminate_child(Other, :key)
    assert :ping = Flock.Registry.send({Flock, :key}, :ping)
    assert Process.alive?(pid)
    assert :ok = PoolAPI.terminate_child(Pool, :key)
    assert :ok = PoolAPI.terminate_child(Pool, :key)
    assert catch_exit(Flock.Registry.send({Flock, :key}, :ping))
  end

  test "a busy lock does not block other children" do
    {:ok, session} = Postgrex.start_link(config())
    id = Flock.Session.id("test", :busy)
    Postgrex.query!(session, "SELECT pg_advisory_lock($1)", [id])
    start_supervised!({PoolAPI, name: Pool})
    spec = {Worker, self()}
    assert {:error, :timeout} = PoolAPI.ensure_child(Pool, spec, key: :busy, timeout: 15)
    assert {:ok, pid} = PoolAPI.ensure_child(Pool, spec, key: :other)
    assert_receive {:started, ^pid}
    Postgrex.query!(session, "SELECT pg_advisory_unlock($1)", [id])
    assert_receive {:started, other}, 750
    refute other == pid
    GenServer.stop(session)
  end

  @tag capture_log: true
  test "loss of the session stops the generation before local recovery" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, old}, 750
    ref = Process.monitor(old)
    session = :sys.get_state(Flock).session
    {:ok, backend} = Flock.Session.heartbeat(session, 500)
    {:ok, admin} = Postgrex.start_link(config())

    assert [[true]] =
             Postgrex.query!(admin, "SELECT pg_terminate_backend($1)", [
               backend
             ]).rows

    assert_receive {:DOWN, ^ref, :process, ^old, _}, 750
    assert_receive {:started, new}, 750
    assert new != old
    assert session != :sys.get_state(Flock).session
    GenServer.stop(admin)
  end

  @tag capture_log: true
  test "drain survives coordinator restart and stale events", %{root: root} do
    start_supervised!({PoolAPI, name: Pool})
    assert {:ok, _} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :k)
    assert_receive {:started, _}
    Flock.drain()
    Supervisor.terminate_child(root, Flock.Coordinator)
    assert eventually(fn -> :pg.get_members(Flock.Groups, {"test", :pool, Pool}) == [] end)
    {:ok, pid} = Supervisor.restart_child(root, Flock.Coordinator)
    assert eventually(fn -> map_size(:sys.get_state(pid).wanted) == 1 end)
    send(pid, {:DOWN, make_ref(), :process, self(), :normal})
    send(pid, :tick)
    send(Pool, :stale)
    assert :draining = Flock.status()
    assert [] = Flock.members()
    assert nil == Flock.whereis(:k)
    refute_received {:started, _}
  end

  @tag options: [
         connection: [hostname: "127.0.0.1", port: 1, username: "postgres", database: "postgres"]
       ],
       capture_log: true
  test "an unavailable database cannot admit children" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert :disconnected = Flock.status()
    assert Flock.members() == []
    assert :ok = Flock.drain()
    assert :draining = Flock.status()
    refute_received {:started, _}
  end

  def with_info(parent) do
    {:ok, pid} = Worker.start_link(parent)
    {:ok, pid, :extra}
  end

  test "supports start metadata and releases locks after ignored starts" do
    start_supervised!(Flock.singleton(%{id: :meta, start: {__MODULE__, :with_info, [self()]}}))
    assert_receive {:started, _}, 750
    start_supervised!(Flock.singleton(%{id: :ignored, start: {__MODULE__, :ignore, []}}))
    assert nil == Flock.whereis(:ignored)
    assert eventually(fn -> map_size(:sys.get_state(Flock).active) == 1 end)
  end

  def ignore, do: :ignore

  @tag options: [discovery: [:"missing@127.0.0.1"]]
  test "discovery only considers explicit peers" do
    assert :ready = Flock.status()
    {channel, peers} = discovery = :sys.get_state(Flock).discovery
    assert nil == Flock.Discovery.peer(discovery, "another", hd(Map.keys(peers)))
    session = :sys.get_state(Flock).session

    coordinator = Process.whereis(Flock)
    payload = hd(Map.keys(peers))
    :erlang.trace(coordinator, true, [:receive])
    assert {:ok, _} = Flock.Session.notify(session, channel, payload, 500)

    assert_receive {:trace, ^coordinator, :receive,
                    {:announcement, ^session, ^channel, ^payload}},
                   500

    :erlang.trace(coordinator, false, [:receive])

    assert eventually(fn -> :sys.get_state(Flock).connecting == %{} end)
    send(Flock, :tick)
    assert :ready = Flock.status()
    assert {:ok, _} = Flock.Discovery.announce(session, discovery, 500)
  end

  test "notification payloads are bound literally and LISTEN accepts only generated identifiers" do
    {:ok, session} = Flock.Session.start_link(config())
    {channel, _} = Flock.Discovery.new("quotes", [])
    assert :error = Flock.Session.listen(session, channel <> "; SELECT 1", 500)
    assert :ok = Flock.Session.listen(session, channel, 500)
    payload = "O'Brien'); SELECT 1; --"
    assert {:ok, _} = Flock.Session.notify(session, channel, payload, 500)
    assert_receive {:announcement, ^session, ^channel, ^payload}, 500
    GenServer.stop(session)
  end

  @tag capture_log: true
  test "a rejected notification discards the session" do
    session = :sys.get_state(Flock).session
    monitor = Process.monitor(session)
    assert :error = Flock.Session.notify(session, "flock_test", String.duplicate("a", 8000), 500)
    assert_receive {:DOWN, ^monitor, :process, ^session, :shutdown}, 500
  end

  @tag capture_log: true
  test "failed local supervisor resets the session" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, old}, 750
    Process.exit(:sys.get_state(Flock).worker_supervisor, :kill)
    assert_receive {:started, new}, 750
    refute old == new
  end

  @tag options: [interval: 5000]
  test "the session exit signal closes admission before a heartbeat" do
    assert :ready = Flock.status()
    Process.exit(:sys.get_state(Flock).session, :kill)
    assert eventually(fn -> Flock.status() == :disconnected end)
  end

  @tag options: [discovery: [:local], interval: 5000], capture_log: true
  test "losing the discovery listener closes admission and stops the current worker" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, worker}, 750
    monitor = Process.monitor(worker)
    session = :sys.get_state(Flock).session
    {listener, _} = :sys.get_state(session).listener
    Process.exit(listener, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, _}, 500
    assert :disconnected = Flock.status()
  end

  @tag options: [discovery: [:local], query_timeout: 0, interval: 5000]
  test "a timed out handshake does not open admission" do
    assert :disconnected = Flock.status()
  end

  # Apply the short timeout to the stalled request, after the real database handshake.
  defp suspend_session do
    assert :ready = Flock.status()
    state = :sys.replace_state(Flock, &%{&1 | timeout: 50})
    :ok = :sys.suspend(state.session)
  end

  @tag options: [interval: 5000]
  test "an ambiguous claim discards the whole session" do
    suspend_session()
    start_supervised!(Flock.singleton({Worker, self()}))
    assert :disconnected = Flock.status()
    refute_received {:started, _}
  end

  @tag options: [interval: 5000]
  test "an unconfirmed release also closes the session" do
    start_supervised!({PoolAPI, name: Pool})
    assert {:ok, _} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :k)
    suspend_session()
    assert :ok = PoolAPI.terminate_child(Pool, :k)
    assert :disconnected = Flock.status()
  end

  @tag options: [interval: 5000]
  test "silent socket loss is detected by the next heartbeat" do
    suspend_session()
    send(Flock, :tick)
    assert :disconnected = Flock.status()
  end

  @tag capture_log: true
  test "a pool member lost mid-request reports unavailability" do
    start_supervised!({PoolAPI, name: Pool})
    {:ok, pid} = Agent.start(fn -> nil end)
    :pg.join(Flock.Groups, {"test", :pool, Pool}, pid)
    assert {:error, :unavailable} = PoolAPI.terminate_child(Pool, :missing)
  end

  @tag options: [balancer: PreferRemote]
  test "falls back when the preferred peer never claims" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, _}, 750
  end

  test "a standby skips a visible owner and takes over only after drain" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, owner}, 750

    start_supervised!(
      {Flock, name: Backup, namespace: "test", connection: config(), interval: 25},
      id: Backup
    )

    start_supervised!(Flock.singleton({Worker, self()}, flock: Backup))
    assert :sys.get_state(Backup).active == %{}
    assert eventually(fn -> owner == Flock.whereis(Worker, Backup) end)
    :ok = Flock.drain()
    assert_receive {:started, successor}, 750
    refute Process.alive?(owner)
    assert eventually(fn -> successor == Flock.whereis(Worker, Backup) end)
    assert :draining == Flock.status()
  end

  test "rendezvous is independent of node order and preserves unrelated placements" do
    for key <- 1..1000 do
      winner = Flock.Balancer.choose_node(key, [:a, :b])
      assert winner == Flock.Balancer.choose_node(key, [:b, :a])
      assert Flock.Balancer.choose_node(key, [:a, :b, :c]) in [winner, :c]
    end
  end

  test "withdrawal persists while the coordinator is down", %{root: root} do
    start_supervised!({PoolAPI, name: Pool})
    spec = {Worker, self()}
    assert {:ok, _} = PoolAPI.ensure_child(Pool, spec, key: :removed)
    Supervisor.terminate_child(root, Flock.Coordinator)
    assert eventually(fn -> :pg.get_members(Flock.Groups, {"test", :pool, Pool}) == [] end)
    assert {:error, :unavailable} = PoolAPI.ensure_child(Pool, spec, key: :another)
    assert :ok = PoolAPI.terminate_child(Pool, :removed)
    {:ok, _} = Supervisor.restart_child(root, Flock.Coordinator)
    assert eventually(fn -> :pg.get_members(Flock.Groups, {"test", :pool, Pool}) != [] end)
    assert :sys.get_state(Flock).wanted == %{}
  end

  test "worker startup can look up a sibling without blocking the coordinator" do
    start_supervised!({PoolAPI, name: Pool})
    {:ok, healthy} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :healthy)

    {:ok, other} =
      PoolAPI.ensure_child(Pool, {Agent, fn -> Flock.whereis(:healthy) end}, key: :dependent)

    assert ^healthy = Agent.get(other, & &1)
    assert Process.alive?(healthy)
  end

  test "an incompatible declaration on a later member cannot leave a rejected spec" do
    start_supervised!({PoolAPI, name: Pool})

    start_supervised!(
      {Flock, name: Backup, namespace: "test", connection: config(), interval: 25},
      id: Backup
    )

    standby = start_supervised!({PoolAPI, name: Other, flock: Backup})
    :pg.join(Flock.Groups, {"test", :pool, Pool}, standby)
    start_supervised!(Flock.singleton({Worker, self()}, flock: Backup, key: :k))
    assert_receive {:started, _}, 750
    assert {:error, :conflict} = PoolAPI.ensure_child(Pool, {Agent, &Map.new/0}, key: :k)
    assert :sys.get_state(Pool).specs == %{}
    assert :sys.get_state(Other).specs == %{}
    assert :ok = Flock.drain(Backup)
    send(Flock, :tick)
    assert :sys.get_state(Flock).wanted == %{}
  end

  test "two requests that pass preflight cannot replace one another" do
    start_supervised!({PoolAPI, name: Pool})
    spec = Supervisor.child_spec({Worker, self()}, [])
    other = Supervisor.child_spec({Agent, &Map.new/0}, [])
    assert :ok = GenServer.call(Pool, {:check, :race, spec})
    assert :ok = GenServer.call(Pool, {:check, :race, other})
    assert :added = GenServer.call(Pool, {:add, :race, spec})
    assert {:error, :conflict} = GenServer.call(Pool, {:add, :race, other})
    assert_receive {:started, _}, 750
  end

  # Each caller is a separate process, as in two overlapping ensure_child calls.
  defp add_from(caller, key, spec) do
    Agent.get(caller, fn _ -> GenServer.call(Pool, {:add, key, spec}) end)
  end

  defp callers do
    for id <- [:first, :second], do: start_supervised!({Agent, fn -> id end}, id: id)
  end

  test "a declaration disappears only after every overlapping request has failed" do
    start_supervised!({PoolAPI, name: Pool})
    spec = Supervisor.child_spec({Worker, self()}, [])
    [first, second] = callers()
    assert :added = add_from(first, :shared, spec)
    assert :ok = add_from(second, :shared, spec)
    assert_receive {:started, worker}, 750
    monitor = Process.monitor(worker)

    send(Pool, {:rollback, :shared, first})
    assert Map.has_key?(:sys.get_state(Pool).specs, :shared)
    assert GenServer.call(worker, :ping) == :pong

    send(Pool, {:rollback, :shared, second})
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert :sys.get_state(Pool).specs == %{}
  end

  test "a late confirmation cannot settle a request that replaced it" do
    start_supervised!({PoolAPI, name: Pool})
    spec = Supervisor.child_spec({Worker, self()}, [])
    [first, second] = callers()
    assert :added = add_from(first, :replaced, spec)
    assert :ok = PoolAPI.terminate_child(Pool, :replaced)
    assert :added = add_from(second, :replaced, spec)
    send(Pool, {:commit, :replaced, first})
    send(Pool, {:rollback, :replaced, second})
    assert :sys.get_state(Pool).specs == %{}
  end

  defp running(key) do
    start_supervised!(Flock.singleton({Worker, self()}, key: key))
    assert_receive {:started, worker}, 500
    assert eventually(fn -> Flock.whereis(key) == worker end)
    worker
  end

  test "a rejected coordinator start cannot change the live coordinator's registry" do
    worker = running(:worker)
    coordinator = Process.whereis(Flock)
    conflicting = [namespace: "other", connection: config()]
    assert {:error, _} = start_supervised({Flock, conflicting}, id: :conflicting)
    assert Process.whereis(Flock) == coordinator
    assert :ready = Flock.status()
    assert :pong = GenServer.call(worker, :ping)
    assert Flock.whereis(:worker) == worker
  end

  @tag options: [interval: 5_000]
  test "a failed broadcast cannot withdraw a concurrent successful declaration" do
    assert :ready = Flock.status()
    lock_id = Flock.Session.id("test", :shared)
    probe = start_supervised!({Flock.Session, config()})
    assert {:ok, true} = Flock.Session.try_lock(probe, lock_id, 500)
    backup = [name: Backup, namespace: "test", connection: config(), interval: 5_000]
    start_supervised!({Flock, backup}, id: Backup)
    assert :ready = Flock.status(Backup)

    local = start_supervised!({PoolAPI, name: Pool})
    other = start_supervised!({PoolAPI, name: Other, flock: Backup})
    group = {"test", :pool, Pool}
    :ok = :pg.join(Flock.Groups, group, other)
    assert Enum.sort(:pg.get_members(Flock.Groups, group)) == [local, other]

    # The second pool's preflight succeeds, but its coordinator rejects the key.
    start_supervised!(Flock.singleton({Agent, &Map.new/0}, flock: Backup, key: :shared))
    assert :ready = Flock.status(Backup)
    :ok = :sys.suspend(Backup)
    child = {Worker, self()}

    {request, worker} =
      try do
        assert {:ok, true} = Flock.Session.unlock(probe, lock_id, 500)
        assert 1 = :erlang.trace(other, true, [:receive])
        request = Task.async(fn -> PoolAPI.ensure_child(Pool, child, key: :shared) end)
        assert_receive {:trace, ^other, :receive, {:"$gen_call", _, {:add, :shared, _}}}, 500
        assert_receive {:started, worker}, 500
        assert eventually(fn -> Flock.whereis(:shared) == worker end)

        # Model a membership change while the first broadcast is in flight.
        # The first caller retains its target snapshot. The second sees only local.
        :ok = :pg.leave(Flock.Groups, group, other)
        assert {:ok, ^worker} = PoolAPI.ensure_child(Pool, child, key: :shared, timeout: 500)
        {request, worker}
      after
        :erlang.trace(other, false, [:receive])
        :ok = :sys.resume(Backup)
      end

    assert {:error, :conflict} = Task.await(request, 500)
    # The pool has handled the rollback once it answers.
    assert Map.has_key?(:sys.get_state(Pool).specs, :shared)
    assert :ready = Flock.status()
    assert Flock.whereis(:shared) == worker
    assert :pong = GenServer.call(worker, :ping)
  end

  test "a blocked init holds up neither other keys nor the coordinator" do
    start_supervised!(Flock.singleton(blocked_init(self()), key: :slow))
    assert_receive {:initializing, blocked}, 500
    worker = running(:quick)
    assert [%{status: :ready, workers: 1, declared: 2}] = Flock.Metrics.snapshot()
    assert Flock.whereis(:slow) == nil
    assert :ok = stop_supervised({Flock, Flock, :quick})
    assert eventually(fn -> not Process.alive?(worker) end)

    send(blocked, :open)
    assert eventually(fn -> Flock.whereis(:slow) == blocked end)
    assert [%{workers: 1, declared: 1}] = Flock.Metrics.snapshot()
  end

  @tag options: [interval: 5_000], capture_log: true
  test "session loss revokes a running worker while an unrelated init is blocked" do
    assert :ready = Flock.status()
    worker = running(:healthy)
    assert :pong = GenServer.call(worker, :ping)
    session = :sys.get_state(Flock).session
    assert {:ok, backend} = Flock.Session.heartbeat(session, 500)
    observer = start_supervised!({Postgrex, config()})
    assert locked?(observer, "test", :healthy)
    worker_ref = Process.monitor(worker)
    session_ref = Process.monitor(session)
    start_supervised!(Flock.singleton(blocked_init(self()), key: :blocked))
    assert_receive {:initializing, blocked}, 500
    blocked_ref = Process.monitor(blocked)

    assert [[true]] =
             Postgrex.query!(observer, "SELECT pg_terminate_backend($1, $2)", [backend, 500]).rows

    # Another session can take the real lock while the init is still blocked.
    refute locked?(observer, "test", :healthy)

    # Drive session failure detection directly, independent of coordinator progress.
    assert :error = Flock.Session.heartbeat(session, 500)
    assert_receive {:DOWN, ^session_ref, :process, ^session, _}, 500

    # Revocation must not depend on an unrelated worker completing init. That
    # worker has lost its lock too, even though it ignores exit signals.
    assert_receive {:DOWN, ^worker_ref, :process, ^worker, :shutdown}, 500
    assert_receive {:DOWN, ^blocked_ref, :process, ^blocked, :killed}, 500

    send(Flock, :tick)
    send(Flock, :tick)
    assert_receive {:started, recovered}, 500
    assert eventually(fn -> Flock.whereis(:healthy) == recovered end)
    assert_receive {:initializing, replacement}, 500
    # A planned stop waits for init, so a blocked one would hold up the teardown.
    send(replacement, :open)
    assert eventually(fn -> Flock.whereis(:blocked) == replacement end)
  end

  @tag capture_log: true
  test "a killed coordinator takes its workers along" do
    worker = running(:any)
    monitor = Process.monitor(worker)
    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert_receive {:started, replacement}, 750
    assert eventually(fn -> Flock.whereis(:any) == replacement end)
  end

  @tag capture_log: true
  test "a killed coordinator or supervisor takes a blocked init along before the next one starts" do
    start_supervised!(Flock.singleton(blocked_init(self()), key: :blocked))
    assert_receive {:initializing, first}, 500

    last =
      for name <- [Flock, Flock.Workers], reduce: first do
        blocked ->
          monitor = Process.monitor(blocked)
          Process.exit(Process.whereis(name), :kill)
          assert_receive {:initializing, replacement}, 750
          assert_received {:DOWN, ^monitor, :process, ^blocked, :killed}
          replacement
      end

    send(last, :open)
    assert eventually(fn -> Flock.whereis(:blocked) == last end)
    refute_received {:initializing, _}
  end

  test "reports from runners that no longer own a key are ignored" do
    worker = running(:any)
    lock_id = Flock.Session.id("test", :any)
    send(Flock, {:started, lock_id, self(), self()})
    send(Flock, {:kept, lock_id, self(), :defer})
    assert :ready = Flock.status()
    assert :pg.get_members(Flock.Groups, {"test", :worker, :any}) == [worker]
  end

  def explode, do: raise("no configuration")

  test "failed starts explain themselves and release the lock" do
    probe = start_supervised!({Postgrex, config()})
    raising = %{id: :raising, start: {__MODULE__, :explode, []}}
    invalid = %{id: :invalid, start: {Agent, :start_link, []}, shutdown: -1}

    log =
      capture_log(fn ->
        for spec <- [raising, invalid], do: start_supervised!(Flock.singleton(spec))
        send(Flock, :tick)
        assert :ready = Flock.status()
        # Runners log before they exit, so their locks are free only afterwards.
        assert eventually(fn -> map_size(:sys.get_state(Flock).active) == 0 end)

        for key <- [:raising, :invalid],
            do: assert(eventually(fn -> not locked?(probe, "test", key) end))
      end)

    assert log =~ "Flock could not start :raising: ** (RuntimeError) no configuration"
    assert log =~ "Flock could not start :invalid: {:error, {:invalid_shutdown, -1}}"
  end

  @tag options: [interval: 5_000], capture_log: true
  test "memberships return after a process-group crash without a reconciliation" do
    assert :ready = Flock.status()
    pool = start_supervised!({PoolAPI, name: Pool})
    assert {:ok, worker} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :kept)
    assert_receive {:started, ^worker}
    Process.exit(Process.whereis(Flock.Groups), :kill)
    assert eventually(fn -> Flock.whereis(:kept) == worker end)
    assert eventually(fn -> Flock.members() == [Process.whereis(Flock)] end)
    assert eventually(fn -> length(Flock.Metrics.snapshot()) == 1 end)
    assert eventually(fn -> :pg.get_members(Flock.Groups, {"test", :pool, Pool}) == [pool] end)
    assert GenServer.call(worker, :ping) == :pong

    # A repeated join would leave a stale member behind after the only leave.
    assert :ok = PoolAPI.terminate_child(Pool, :kept)
    assert Flock.whereis(:kept) == nil
    refute_received {:started, _}
  end

  @tag options: [interval: 5_000], capture_log: true
  test "missing process groups hide workers but neither stop them nor crash callers" do
    assert :ready = Flock.status()
    start_supervised!({PoolAPI, name: Pool})
    child = {Worker, self()}
    assert {:ok, kept} = PoolAPI.ensure_child(Pool, child, key: :kept)
    assert_receive {:started, ^kept}
    coordinator = Process.whereis(Flock)
    {:ok, supervisor} = :application.get_supervisor(:flock_otp)
    on_exit(fn -> Supervisor.restart_child(supervisor, Flock.Groups) end)
    :ok = Supervisor.terminate_child(supervisor, Flock.Groups)
    assert Flock.whereis(:kept) == nil
    assert {:error, :unavailable} = PoolAPI.ensure_child(Pool, child, key: :hidden)
    assert_receive {:started, hidden}, 500
    send(Flock, :tick)
    assert :ready = Flock.status()

    {:ok, _} = Supervisor.restart_child(supervisor, Flock.Groups)
    assert eventually(fn -> Flock.whereis(:hidden) == hidden end)
    assert {:ok, ^hidden} = PoolAPI.ensure_child(Pool, child, key: :hidden)
    assert Flock.whereis(:kept) == kept
    assert Process.whereis(Flock) == coordinator
    refute_received {:started, _}
  end
end
