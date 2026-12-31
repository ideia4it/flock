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
    {:ok, _} = :peer.call(peer, FlockLab.Peer, :start, [children])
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
end
