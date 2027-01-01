defmodule Flock.ClusterTest do
  use ExUnit.Case
  import FlockLab
  alias Flock.DynamicSupervisor, as: Pool

  setup_all do
    opts = %{
      name: :peer.random_name(),
      host: ~c"127.0.0.1",
      longnames: true,
      connection: :standard_io,
      args: [~c"+S", ~c"2", ~c"-setcookie", Atom.to_charlist(Node.get_cookie())]
    }

    {:ok, peer, remote} = :peer.start(opts)
    on_exit(fn -> if Process.alive?(peer), do: :peer.stop(peer) end)
    :ok = :peer.call(peer, :code, :add_paths, [:code.get_path()])
    {:ok, _} = :peer.call(peer, Application, :ensure_all_started, [:flock_otp])

    for file <- ~w(peer resumable worker) do
      :peer.call(peer, Code, :require_file, [Path.join(__DIR__, "support/#{file}.exs")])
    end

    %{peer: peer, remote: remote}
  end

  test "a joining node leaves the owner alone, then takes over after drain", %{
    peer: peer,
    remote: remote
  } do
    start_supervised!(
      {Flock, namespace: "cluster", connection: config(), interval: 25, discovery: [remote]}
    )

    start_supervised!({Pool, name: ClusterPool})
    spec = {Agent, &Map.new/0}
    assert {:ok, first} = Pool.ensure_child(ClusterPool, spec, key: :stable)
    Agent.update(first, &Map.put(&1, :state, 42))
    options = [namespace: "cluster", connection: config(), interval: 25, discovery: [node()]]
    children = [{Flock, options}, {Pool, name: ClusterPool}]
    start_remote(peer, children)
    assert eventually(fn -> length(Flock.members()) == 2 end)

    assert eventually(fn ->
             length(:pg.get_members(Flock.Groups, {"cluster", :pool, ClusterPool})) == 2
           end)

    assert {:ok, ^first} = Pool.ensure_child(ClusterPool, spec, key: :stable)
    assert Agent.get(first, &Map.fetch!(&1, :state)) == 42
    assert :ok = Flock.drain()
    refute Process.alive?(first)

    assert eventually(fn ->
             match?(pid when is_pid(pid) and node(pid) == remote, Flock.whereis(:stable))
           end)

    assert %{} = Agent.get(Flock.via(:stable), Map, :new, [])
    assert :draining = Flock.status()
  end

  defp start_remote(peer, children) do
    {:ok, root} = :peer.call(peer, FlockLab.Peer, :start, [children])
    on_exit(fn -> :peer.call(peer, Supervisor, :stop, [root]) end)
  end

  defp grouped(key, weight) do
    Flock.singleton({Agent, &Map.new/0}, key: key, anti_affinity: :heavy, weight: weight)
  end

  defp owners(keys) do
    Enum.map(keys, fn key ->
      pid = Flock.whereis(key)
      pid && node(pid)
    end)
  end

  test "passive placement spreads heavy workers, breaks ties by weight and survives drain", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    # A node claims a key meant for another one after waiting a single round, so
    # the test decides when each round runs.
    options = [namespace: "passive", connection: config(), interval: 5_000]
    start_supervised!({Flock, options})
    start_supervised!(grouped(:video, 10))
    send(Flock, :tick)
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    original = Flock.whereis(:video)

    start_remote(peer, [
      {Flock, options},
      grouped(:video, 10),
      grouped(:images, 5),
      grouped(:reports, 1)
    ])

    assert eventually(fn -> length(Flock.members()) == 2 end)
    start_supervised!(grouped(:images, 5))
    start_supervised!(grouped(:reports, 1))
    keys = [:video, :images, :reports]
    candidates = for key <- keys, do: {"passive", :candidate, Flock.Session.id("passive", key)}
    remote_members = &:peer.call(peer, :pg, :get_members, [Flock.Groups, &1])
    assert eventually(fn -> Enum.all?(candidates, &(length(remote_members.(&1)) == 2)) end)
    assert eventually(fn -> remote_members.({"passive", :worker, :video}) == [original] end)
    send({Flock, remote}, :tick)
    assert eventually(fn -> owners(keys) == [node(), remote, remote] end)
    assert Flock.whereis(:video) == original
    start_supervised!(Flock.singleton({Agent, &Map.new/0}, key: :local_only))
    assert eventually(fn -> owners([:local_only]) == [node()] end)
    :ok = :peer.call(peer, Flock, :drain, [])
    assert eventually(fn -> owners(keys) == [node(), nil, nil] end)
    # The server frees the locks shortly after the drained session closes.
    probe = start_supervised!({Postgrex, config()})
    assert eventually(fn -> not Enum.any?(keys -- [:video], &locked?(probe, "passive", &1)) end)
    send(Flock, :tick)
    assert eventually(fn -> owners(keys) == [node(), node(), node()] end)
    assert Flock.whereis(:video) == original
  end

  test "active placement moves only one of two colocated workers to a joining node", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "active", connection: config(), interval: 25, rebalance: :active]
    start_supervised!({Flock, options})
    start_supervised!(grouped(:video, 10))
    start_supervised!(grouped(:images, 5))
    keys = [:video, :images]
    assert eventually(fn -> owners(keys) == [node(), node()] end)
    initial = Enum.map(keys, &Flock.whereis/1)
    start_remote(peer, [{Flock, options}, grouped(:video, 10), grouped(:images, 5)])
    assert eventually(fn -> Enum.sort(owners(keys)) == Enum.sort([node(), remote]) end)
    settled = Enum.map(keys, &Flock.whereis/1)
    assert length(initial -- settled) == 1

    for _ <- 1..3 do
      send(Flock, :tick)
      assert :ready = Flock.status()
      assert Enum.map(keys, &Flock.whereis/1) == settled
    end
  end

  test "active placement waits until every local worker has settled", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "settling", connection: config(), interval: 25, rebalance: :active]
    start_supervised!({Flock, options})
    start_supervised!(grouped(:video, 10))
    start_supervised!(grouped(:images, 5))
    keys = [:video, :images]
    assert eventually(fn -> owners(keys) == [node(), node()] end)
    start_supervised!(Flock.singleton(blocked_init(self()), key: :slow))
    assert_receive {:initializing, blocked}, 500
    start_remote(peer, [{Flock, options}, grouped(:video, 10), grouped(:images, 5)])
    assert eventually(fn -> length(Flock.members()) == 2 end)

    for _ <- 1..3 do
      send(Flock, :tick)
      assert :ready = Flock.status()
      assert owners(keys) == [node(), node()]
    end

    send(blocked, :open)
    assert eventually(fn -> Enum.sort(owners(keys)) == Enum.sort([node(), remote]) end)
  end

  test "concurrent requests share the group across nodes and recover on peer shutdown", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "concurrent", connection: config(), interval: 60]
    family = {Pool, name: Encoders, anti_affinity: :heavy}
    start_supervised!({Flock, options})
    start_supervised!(family)
    {:ok, root} = :peer.call(peer, FlockLab.Peer, :start, [[{Flock, options}, family]])

    on_exit(fn ->
      if :peer.call(peer, Process, :alive?, [root]),
        do: :peer.call(peer, Supervisor, :stop, [root])
    end)

    assert eventually(fn ->
             length(Flock.members()) == 2 and
               length(:pg.get_members(Flock.Groups, {"concurrent", :pool, Encoders})) == 2
           end)

    keys = [:first, :second, :third, :fourth]

    tasks =
      Enum.map(keys, fn key ->
        Task.async(fn -> Pool.ensure_child(Encoders, {Agent, &Map.new/0}, key: key) end)
      end)

    results = Task.await_many(tasks, 800)
    assert Enum.all?(results, &match?({:ok, _}, &1))
    assert Enum.frequencies(owners(keys)) == %{node() => 2, remote => 2}
    :ok = :peer.call(peer, Supervisor, :stop, [root])
    assert eventually(fn -> owners(keys) == List.duplicate(node(), 4) end)
  end

  test "manual move can defer and then transfers state in both directions", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "handoff", connection: config(), interval: 30]
    child = Flock.singleton({FlockLab.Resumable, self()}, key: :video, handoff: true, version: 2)
    start_supervised!({Flock, options})
    start_supervised!(child)
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    owner = Flock.whereis(:video)
    start_remote(peer, [{Flock, options}, child])
    assert eventually(fn -> length(Flock.members()) == 2 end)
    :ok = GenServer.call(owner, {:set, 42, true})
    assert :defer = Flock.handoff(:video, remote)
    assert GenServer.call(owner, :read) == 42
    :ok = GenServer.call(owner, {:set, 43, false})
    assert :ok = Flock.handoff(:video, remote)
    assert_receive {:snapshot, ^owner, %{reason: :manual, destination: ^remote, key: :video}}
    assert_receive {:restore, other, %{reason: :manual, version: 2}, 43}, 500
    assert node(other) == remote
    refute Process.alive?(owner)
    assert GenServer.call(other, :read) == 43
    :ok = :peer.call(peer, Flock, :drain, [])
    assert_receive {:restore, last, %{reason: :drain, source: ^remote}, 43}, 500
    assert eventually(fn -> Flock.whereis(:video) == last end)
    assert GenServer.call(last, :read) == 43
  end

  test "a target that stops responding leaves the original worker usable", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "timeout", connection: config(), interval: 30]

    child =
      Flock.singleton({FlockLab.Resumable, self()},
        key: :video,
        handoff: true,
        handoff_timeout: 60
      )

    start_supervised!({Flock, options})
    start_supervised!(child)
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    owner = Flock.whereis(:video)
    start_remote(peer, [{Flock, options}, child])
    coordinator = :peer.call(peer, Process, :whereis, [Flock])
    assert eventually(fn -> coordinator in Flock.members() end)
    :ok = :sys.suspend(coordinator)

    try do
      assert {:error, :unavailable} = Flock.handoff(:video, remote)
      assert_receive {:snapshot, ^owner, %{reason: :manual}}, 300
      assert GenServer.call(owner, :read) == 0
    after
      :sys.resume(coordinator)
    end
  end

  test "removing a worker interrupts its handoff and answers the caller", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "interrupted", connection: config(), interval: 30]

    child =
      Flock.singleton({FlockLab.Resumable, self()},
        key: :video,
        handoff: true,
        handoff_timeout: 300
      )

    start_supervised!({Flock, options})
    start_supervised!(child)
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    owner = Flock.whereis(:video)
    start_remote(peer, [{Flock, options}, child])
    coordinator = :peer.call(peer, Process, :whereis, [Flock])
    assert eventually(fn -> coordinator in Flock.members() end)
    :ok = :sys.suspend(coordinator)

    try do
      request = Task.async(fn -> Flock.handoff(:video, remote) end)
      assert_receive {:snapshot, ^owner, %{reason: :manual}}, 300
      assert {:error, :unavailable} = Flock.handoff(:video, remote)
      monitor = Process.monitor(owner)
      :ok = stop_supervised(child.id)
      assert_receive {:DOWN, ^monitor, :process, ^owner, :shutdown}, 150
      assert {:error, :unavailable} = Task.await(request, 800)
    after
      :sys.resume(coordinator)
    end

    # The withdrawn node takes no further part. The peer starts from scratch.
    assert eventually(fn ->
             pid = Flock.whereis(:video)
             is_pid(pid) and node(pid) == remote
           end)
  end

  test "active rebalancing waits for a safe snapshot and restores the selected key", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)
    options = [namespace: "safe", connection: config(), interval: 25, rebalance: :active]

    children =
      for key <- [:first, :second] do
        Flock.singleton({FlockLab.Resumable, self()},
          key: key,
          handoff: true,
          anti_affinity: :heavy
        )
      end

    start_supervised!({Flock, options})
    Enum.each(children, &start_supervised!/1)
    assert eventually(fn -> owners([:first, :second]) == [node(), node()] end)
    for key <- [:first, :second], do: GenServer.call(Flock.whereis(key), {:set, 33, true})
    start_remote(peer, [{Flock, options} | children])
    assert_receive {:snapshot, pid, %{reason: :rebalance, key: key}}, 600
    assert GenServer.call(pid, :read) == 33
    :ok = GenServer.call(pid, {:set, 34, false})
    assert_receive {:restore, other, %{reason: :rebalance, key: ^key}, 34}, 600
    assert node(other) == remote
    assert eventually(fn -> Flock.whereis(key) == other end)
    refute Process.alive?(pid)
  end

  test "a process-group restart does not disrupt a healthy locked worker", %{
    peer: peer,
    remote: remote
  } do
    assert Node.connect(remote)

    start_remote(peer, [
      {Flock, namespace: "groups", connection: config(), interval: 5_000},
      Flock.singleton({FlockLab.Worker, self()}, key: :worker)
    ])

    assert_receive {:started, worker}, 500
    coordinator = :peer.call(peer, Process, :whereis, [Flock])
    assert eventually(fn -> :peer.call(peer, Flock, :whereis, [:worker]) == worker end)
    assert :pong = GenServer.call(worker, :ping)

    scope = :peer.call(peer, Process, :whereis, [Flock.Groups])
    {:ok, supervisor} = :peer.call(peer, :application, :get_supervisor, [:flock_otp])
    assert :ok = Supervisor.terminate_child(supervisor, Flock.Groups)
    assert {:ok, replacement} = Supervisor.restart_child(supervisor, Flock.Groups)
    refute replacement == scope
    assert :pong = GenServer.call(worker, :ping)

    # A reconciliation round should restore visibility without discarding ownership.
    send(coordinator, :tick)
    assert :ready = Flock.status(coordinator)
    assert ^worker = :peer.call(peer, Flock, :whereis, [:worker])
    assert :pong = GenServer.call(worker, :ping)
  end

  # Stops the whole VM of the peer, as a suspended machine would. Returns a
  # function that lets it continue.
  defp suspend(peer) do
    os_pid = :peer.call(peer, System, :pid, [])
    signal = fn name -> {_, 0} = System.cmd("kill", [name, os_pid]) end
    on_exit(fn -> signal.("-CONT") end)
    signal.("-STOP")
    fn -> signal.("-CONT") end
  end

  # What the server does once it gives up on a silent client.
  defp end_session(probe, namespace, key) do
    query = """
    SELECT pg_terminate_backend(pid, 1000) FROM pg_locks
    WHERE locktype = 'advisory' AND objsubid = 1 AND granted
      AND (classid::bigint << 32) | objid::bigint = $1
    """

    lock_id = Flock.Session.id(namespace, key)
    assert [[true]] = Postgrex.query!(probe, query, [lock_id]).rows
  end

  describe "suspended owner" do
    setup %{remote: remote} do
      assert Node.connect(remote)
      %{probe: start_supervised!({Postgrex, config()})}
    end

    test "the server releases its lock within the lease", %{peer: peer, probe: probe} do
      start_remote(peer, [
        {Flock, namespace: "lease", connection: config(), interval: 25, lease: 300},
        Flock.singleton({FlockLab.Worker, self()}, key: :worker)
      ])

      assert_receive {:started, _}, 500
      assert locked?(probe, "lease", :worker)
      suspend(peer)
      assert eventually(fn -> not locked?(probe, "lease", :worker) end)
    end

    test "a peer that still sees it takes over once the lock is free", %{
      peer: peer,
      probe: probe
    } do
      options = [namespace: "visible", connection: config(), interval: 25]
      child = Flock.singleton({FlockLab.Worker, self()}, key: :worker)
      start_remote(peer, [{Flock, options}, child])
      assert_receive {:started, original}, 500
      start_supervised!({Flock, options})
      start_supervised!(child)
      assert eventually(fn -> length(Flock.members()) == 2 end)
      assert eventually(fn -> Flock.whereis(:worker) == original end)

      suspend(peer)
      end_session(probe, "visible", :worker)
      assert_receive {:started, replacement}, 500
      assert node(replacement) == node()
      assert eventually(fn -> Flock.whereis(:worker) == replacement end)
    end

    test "it cannot write after it resumes and its key has moved", %{
      peer: peer,
      remote: remote,
      probe: probe
    } do
      Postgrex.query!(probe, "DROP TABLE IF EXISTS flock_test_writes", [])
      Postgrex.query!(probe, "CREATE TABLE flock_test_writes (owner text)", [])
      options = [namespace: "stale", connection: config(), interval: 25]
      # The worker keeps the name of the pool it writes through.
      worker = %{id: :writer, start: {Agent, :start_link, [Function, :identity, [FlockLab.Pool]]}}
      children = [{Flock, options}, Flock.singleton(worker)]
      start_remote(peer, [{Postgrex, [name: FlockLab.Pool] ++ config()} | children])
      whereis = fn -> :peer.call(peer, Flock, :whereis, [:writer]) end
      assert eventually(fn -> is_pid(whereis.()) end)
      original = whereis.()
      Enum.each(children, &start_supervised!/1)

      write = fn owner ->
        query = "INSERT INTO flock_test_writes (owner) VALUES ($1)"
        :peer.call(peer, Agent, :get, [original, Postgrex, :query, [query, [owner]]])
      end

      assert {:ok, _} = write.("before")
      # After a pause the worker may run before its coordinator does.
      :ok = :peer.call(peer, :sys, :suspend, [Flock])
      on_exit(fn -> :peer.call(peer, :sys, :resume, [Flock]) end)
      resume = suspend(peer)
      end_session(probe, "stale", :writer)
      # Distribution gives up on the silent node and hides its worker.
      true = Node.disconnect(remote)
      assert eventually(fn -> owners([:writer]) == [node()] end)

      resume.()
      write.("after")
      writes = Postgrex.query!(probe, "SELECT owner FROM flock_test_writes", []).rows
      Postgrex.query!(probe, "DROP TABLE flock_test_writes", [])
      assert writes == [["before"]]
    end
  end
end
