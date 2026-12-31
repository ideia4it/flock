defmodule Flock.ShutdownTest do
  use ExUnit.Case
  import FlockLab

  defmodule Barrier do
    use GenServer
    def start_link(parent), do: GenServer.start_link(__MODULE__, parent)
    @impl true
    def init(parent) do
      Process.flag(:trap_exit, true)
      send(parent, {:init, self()})
      {:ok, parent}
    end

    @impl true
    def terminate(_, parent) do
      send(parent, {:stopping, self()})

      receive do
        :finish -> :ok
      end
    end
  end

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
end
