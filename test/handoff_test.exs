defmodule Flock.HandoffTest do
  use ExUnit.Case
  import FlockLab
  alias Flock.Handoff.Context
  alias FlockLab.{MemoryStore, Resumable, Unreliable}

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

  defp offer_to_failing_worker do
    switch = start_supervised!({Agent, fn -> {:error, :offline} end})
    lock_id = Flock.Session.id(FlockLab, :video)
    {:ok, admin} = Postgrex.start_link(config())
    Postgrex.query!(admin, "SELECT pg_advisory_lock($1)", [lock_id])

    start_supervised!(Flock.singleton({Unreliable, {self(), switch}}, key: :video, handoff: true))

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
end
