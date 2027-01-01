defmodule Flock.ShutdownTest do
  use ExUnit.Case
  import FlockLab
  alias FlockLab.{Barrier, Worker}

  test "shutdown holds the lock through terminate even if the worker crashes" do
    start_supervised!({Flock, connection: config(), namespace: "shutdown", interval: 25})
    spec = Supervisor.child_spec({Barrier, self()}, shutdown: 400)
    start_supervised!(Flock.singleton(spec, key: :long))
    assert_receive {:init, pid}, 750
    {:ok, probe} = Postgrex.start_link(config())
    id = Flock.Session.id("shutdown", :long)
    task = Task.async(&Flock.drain/0)
    assert_receive {:stopping, ^pid}, 500
    assert [[false]] = Postgrex.query!(probe, "SELECT pg_try_advisory_lock($1)", [id]).rows
    send(Flock, :tick)
    Process.exit(pid, :kill)
    assert :ok = Task.await(task, 750)

    assert eventually(fn ->
             Postgrex.query!(probe, "SELECT pg_try_advisory_lock($1)", [id]).rows == [[true]]
           end)

    assert :draining = Flock.status()
    refute_received {:init, _}
    GenServer.stop(probe)
  end

  test "a crash queued before drain cannot resurrect a permanent child" do
    start_supervised!({Flock, connection: config(), namespace: "queued", interval: 5000})
    start_supervised!(Flock.singleton({Barrier, self()}))
    assert_receive {:init, pid}, 750
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, _, _, _}
    :ok = Flock.drain()
    send(Flock, :tick)
    assert :draining = Flock.status()
    refute_received {:init, _}
  end

  defp start_flock(interval \\ 25) do
    options = [connection: config(), namespace: "stopping", interval: interval]
    root = start_supervised!({Flock, options})
    assert :ready = Flock.status()
    root
  end

  defp running_barrier(key, shutdown) do
    spec = Supervisor.child_spec({Barrier, self()}, shutdown: shutdown)
    start_supervised!(Flock.singleton(spec, key: key))
    assert_receive {:init, barrier}, 500
    assert eventually(fn -> Flock.whereis(key) == barrier end)
    barrier
  end

  defp running_worker(key) do
    start_supervised!(Flock.singleton({Worker, self()}, key: key))
    assert_receive {:started, worker}, 500
    assert eventually(fn -> Flock.whereis(key) == worker end)
    worker
  end

  defp blocked_worker do
    start_supervised!(Flock.singleton(blocked_init(self()), key: :blocked))
    assert_receive {:initializing, blocked}, 500
    blocked
  end

  test "an uncertain session keeps its locks until the last worker has stopped" do
    start_flock(5_000)
    probe = start_supervised!({Postgrex, config()})
    barrier = running_barrier(:slow, :infinity)
    worker = running_worker(:quick)
    monitor = Process.monitor(worker)
    state = :sys.replace_state(Flock, &%{&1 | timeout: 50})
    :ok = :sys.suspend(state.session)
    send(Flock, :tick)

    # The slow worker delays neither its sibling nor the closed admission.
    assert_receive {:stopping, ^barrier}, 500
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert :disconnected = Flock.status()
    assert locked?(probe, "stopping", :slow)
    send(Flock, :tick)
    assert :disconnected = Flock.status()
    refute_received {:started, _}

    send(barrier, :finish)
    assert eventually(fn -> not locked?(probe, "stopping", :slow) end)
  end

  test "a slow worker does not hold back the locks of others during a drain" do
    start_flock()
    probe = start_supervised!({Postgrex, config()})
    barrier = running_barrier(:slow, :infinity)
    keys = [:first, :second, :third]
    Enum.each(keys, &running_worker/1)
    drain = Task.async(&Flock.drain/0)
    assert_receive {:stopping, ^barrier}, 500
    assert eventually(fn -> not Enum.any?(keys, &locked?(probe, "stopping", &1)) end)
    assert locked?(probe, "stopping", :slow)
    assert Task.yield(drain, 0) == nil
    send(barrier, :finish)
    assert :ok = Task.await(drain, 500)
    assert eventually(fn -> not locked?(probe, "stopping", :slow) end)
  end

  test "a drain finishes a blocked init before it replies and never publishes it" do
    start_flock()
    blocked = blocked_worker()
    first = Task.async(&Flock.drain/0)
    assert eventually(fn -> Flock.status() == :draining end)
    second = Task.async(&Flock.drain/0)
    # A drain that takes long keeps checking its session.
    send(Flock, :tick)
    assert :draining = Flock.status()
    assert Process.alive?(blocked)
    send(blocked, :open)
    assert [:ok, :ok] = Task.await_many([first, second], 500)
    refute Process.alive?(blocked)
    refute_received {:initializing, _}
  end

  @tag capture_log: true
  test "stopping the coordinator still aborts a blocked init when its session dies" do
    root = start_flock()
    blocked = blocked_worker()
    monitor = Process.monitor(blocked)
    session = :sys.get_state(Flock).session
    task = Task.async(fn -> Supervisor.terminate_child(root, Flock.Coordinator) end)
    assert Task.yield(task, 20) == nil
    assert Process.alive?(blocked)
    Process.exit(session, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^blocked, :killed}, 500
    assert :ok = Task.await(task, 500)
  end

  @tag capture_log: true
  test "the locks of a killed coordinator are held until its last worker has stopped" do
    start_flock()
    probe = start_supervised!({Postgrex, config()})
    barrier = running_barrier(:slow, :infinity)
    worker = running_worker(:quick)
    monitor = Process.monitor(worker)
    lock_id = [Flock.Session.id("stopping", :slow)]

    # Another node that waits for the lock gets it as soon as it is free.
    contender =
      Task.async(fn -> Postgrex.query!(probe, "SELECT pg_advisory_lock($1)", lock_id) end)

    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:stopping, ^barrier}, 500
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert Task.yield(contender, 100) == nil
    assert Process.alive?(barrier)
    refute_received {:started, _}

    send(barrier, :finish)
    assert %{num_rows: 1} = Task.await(contender, 500)
    refute Process.alive?(barrier)
    assert_receive {:started, _}, 750
    refute_received {:init, _}
  end

  @tag capture_log: true
  test "a killed runner cannot leave its worker behind while the key moves on" do
    start_flock()
    orphan = running_barrier(:orphan, 20)
    monitor = Process.monitor(orphan)
    {:parent, runner} = Process.info(orphan, :parent)
    Process.exit(runner, :kill)
    assert_receive {:init, replacement}, 750
    assert_received {:DOWN, ^monitor, :process, ^orphan, :killed}
    assert eventually(fn -> Flock.whereis(:orphan) == replacement end)
  end

  test "a brutal kill or an exceeded timeout ends a worker that would not finish" do
    start_flock()

    monitors =
      for shutdown <- [:brutal_kill, 20] do
        barrier = running_barrier(shutdown, shutdown)
        {barrier, Process.monitor(barrier)}
      end

    assert :ok = Flock.drain()

    for {barrier, monitor} <- monitors,
        do: assert_received({:DOWN, ^monitor, :process, ^barrier, :killed})
  end

  test "a supervisor runs as a worker and stops with its own children" do
    start_flock()
    start = {Supervisor, :start_link, [[{Worker, self()}], [strategy: :one_for_one]]}
    start_supervised!(Flock.singleton(%{id: :tree, type: :supervisor, start: start}))
    assert_receive {:started, leaf}, 500
    monitor = Process.monitor(leaf)
    assert :ok = Flock.drain()
    assert_received {:DOWN, ^monitor, :process, ^leaf, :shutdown}
  end
end
