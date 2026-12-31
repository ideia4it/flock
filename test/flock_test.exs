defmodule FlockTest do
  use ExUnit.Case

  defmodule Worker do
    use GenServer
    def start_link(parent), do: GenServer.start_link(__MODULE__, parent)

    def init(parent) do
      send(parent, {:started, self()})
      {:ok, parent}
    end

    def handle_info(:ping, s), do: {:noreply, s}
    def handle_call(:ping, _, s), do: {:reply, :pong, s}
  end

  import FlockLab
  alias Flock.DynamicSupervisor, as: PoolAPI

  setup context do
    opts =
      Keyword.merge(
        [repo: FlockLab, namespace: "test", interval: 25],
        Map.get(context, :opts, [])
      )

    root = start_supervised!({Flock, opts})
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
    {:ok, db} = Postgrex.start_link(config())
    id = Flock.Session.id("test", :busy)
    Postgrex.query!(db, "SELECT pg_advisory_lock($1)", [id])
    start_supervised!({PoolAPI, name: Pool})
    spec = {Worker, self()}
    assert {:error, :timeout} = PoolAPI.ensure_child(Pool, spec, key: :busy, timeout: 15)
    assert {:ok, pid} = PoolAPI.ensure_child(Pool, spec, key: :other)
    assert_receive {:started, ^pid}
    Postgrex.query!(db, "SELECT pg_advisory_unlock($1)", [id])
    assert_receive {:started, other}, 750
    refute other == pid
    GenServer.stop(db)
  end

  @tag capture_log: true
  test "loss of the session stops the generation before local recovery" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, old}, 750
    ref = Process.monitor(old)
    db = :sys.get_state(Flock).db
    {:ok, backend} = Flock.Session.query(db, "SELECT pg_backend_pid()", 500)
    {:ok, admin} = Postgrex.start_link(config())

    assert [[true]] =
             Postgrex.query!(admin, "SELECT pg_terminate_backend($1)", [
               String.to_integer(backend)
             ]).rows

    assert_receive {:DOWN, ^ref, :process, ^old, _}, 750
    assert_receive {:started, new}, 750
    assert new != old
    assert db != :sys.get_state(Flock).db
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

  @tag opts: [
         connection: [hostname: "127.0.0.1", port: 1, username: "postgres", database: "postgres"]
       ],
       capture_log: true
  test "an unavailable database cannot admit children" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert :disconnected = Flock.status()
    assert Flock.members() == []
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
    assert map_size(:sys.get_state(Flock).active) == 1
  end

  def ignore, do: :ignore

  @tag opts: [discovery: [:"missing@127.0.0.1"]]
  test "discovery only considers explicit peers" do
    assert :ready = Flock.status()
    {channel, peers} = discovery = :sys.get_state(Flock).discovery
    assert nil == Flock.Discovery.peer(discovery, "another", hd(Map.keys(peers)))
    db = :sys.get_state(Flock).db

    assert {:ok, _} =
             Flock.Session.query(
               db,
               "SELECT pg_notify('#{channel}','#{hd(Map.keys(peers))}')",
               500
             )

    assert eventually(fn -> :sys.get_state(Flock).connecting == %{} end)
    send(Flock, :tick)
    assert :ready = Flock.status()
    assert {:ok, _} = Flock.Discovery.announce(db, discovery, 500)
    assert :error = Flock.Session.query(db, "SELECT 1,2", 500)
  end

  @tag capture_log: true
  test "failed local supervisor resets the session" do
    start_supervised!(Flock.singleton({Worker, self()}))
    assert_receive {:started, old}, 750
    Process.exit(:sys.get_state(Flock).sup, :kill)
    assert_receive {:started, new}, 750
    refute old == new
  end

  @tag opts: [interval: 5000]
  test "the session exit signal closes admission before a heartbeat" do
    assert :ready = Flock.status()
    Process.exit(:sys.get_state(Flock).db, :kill)
    assert eventually(fn -> Flock.status() == :disconnected end)
  end

  @tag opts: [discovery: [:local], query_timeout: 0, interval: 5000]
  test "an unconfirmed LISTEN does not open admission" do
    assert :disconnected = Flock.status()
  end

  @tag opts: [query_timeout: 50, interval: 5000]
  test "an ambiguous claim discards the whole session" do
    :sys.suspend(:sys.get_state(Flock).db)
    start_supervised!(Flock.singleton({Worker, self()}))
    assert :disconnected = Flock.status()
    refute_received {:started, _}
  end

  @tag opts: [query_timeout: 50, interval: 5000]
  test "an unconfirmed release also closes the session" do
    start_supervised!({PoolAPI, name: Pool})
    assert {:ok, _} = PoolAPI.ensure_child(Pool, {Worker, self()}, key: :k)
    :sys.suspend(:sys.get_state(Flock).db)
    assert :ok = PoolAPI.terminate_child(Pool, :k)
    assert :disconnected = Flock.status()
  end

  @tag opts: [query_timeout: 50, interval: 5000]
  test "silent socket loss is detected by the next heartbeat" do
    :sys.suspend(:sys.get_state(Flock).db)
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

  defmodule PreferRemote do
    @behaviour Flock.Balancer
    @impl true
    def choose_node(_, _), do: :other
  end

  @tag opts: [balancer: PreferRemote]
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
    for k <- 1..1000 do
      winner = Flock.Balancer.choose_node(k, [:a, :b])
      assert winner == Flock.Balancer.choose_node(k, [:b, :a])
      assert Flock.Balancer.choose_node(k, [:a, :b, :c]) in [winner, :c]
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
end
