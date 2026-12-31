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
    {:ok, _} = :peer.call(peer, Application, :ensure_all_started, [:flock])
    :peer.call(peer, Code, :require_file, [Path.join(__DIR__, "support/peer.exs")])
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
    options = [namespace: "passive", connection: config(), interval: 30]
    start_supervised!({Flock, options})
    start_supervised!(grouped(:video, 10))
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
    assert eventually(fn -> owners(keys) == [node(), remote, remote] end)
    assert Flock.whereis(:video) == original
    start_supervised!(Flock.singleton({Agent, &Map.new/0}, key: :local_only))
    assert eventually(fn -> owners([:local_only]) == [node()] end)
    :ok = :peer.call(peer, Flock, :drain, [])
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
end
