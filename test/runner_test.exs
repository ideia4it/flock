defmodule Flock.RunnerTest do
  use ExUnit.Case
  import ExUnit.CaptureLog
  import FlockLab
  alias Flock.{Metrics, Session}
  alias FlockLab.{Barrier, Gate, Resumable, StalledStore, Worker}

  @moduletag capture_log: true

  setup context do
    interval = Map.get(context, :interval, 25)
    root = start_supervised!({Flock, repo: FlockLab, interval: interval})
    assert :ready = Flock.status()
    %{root: root}
  end

  defp declare(child, options), do: start_supervised!(Flock.singleton(child, options))

  defp running(key) do
    declare({Worker, self()}, key: key)
    assert_receive {:started, worker}, 500
    assert eventually(fn -> Flock.whereis(key) == worker end)
    worker
  end

  defp blocked(key) do
    declare({Gate, {self(), key}}, key: key)
    assert_receive {:initializing, pid}, 500
    pid
  end

  defp locked?(probe, key) do
    lock_id = Session.id(FlockLab, key)

    case Postgrex.query!(probe, "SELECT pg_try_advisory_lock($1)", [lock_id]).rows do
      [[true]] ->
        Postgrex.query!(probe, "SELECT pg_advisory_unlock($1)", [lock_id])
        false

      [[false]] ->
        true
    end
  end

  defp parent(pid) do
    {:parent, runner} = Process.info(pid, :parent)
    runner
  end

  test "a blocked init holds up neither other keys nor the coordinator" do
    gate = blocked(:slow)
    worker = running(:quick)
    assert [%{status: :ready, workers: 1, declared: 2}] = Metrics.snapshot()
    assert Flock.whereis(:slow) == nil
    assert :ok = stop_supervised({Flock, Flock, :quick})
    assert eventually(fn -> not Process.alive?(worker) end)

    send(gate, :open)
    assert eventually(fn -> Flock.whereis(:slow) == gate end)
    assert [%{workers: 1, declared: 1}] = Metrics.snapshot()
  end

  test "a lost session kills an init that traps exits, then every key recovers" do
    gate = blocked(:slow)
    worker = running(:quick)
    monitors = for pid <- [gate, worker], do: {pid, Process.monitor(pid)}
    Process.exit(:sys.get_state(Flock).session, :kill)

    for {pid, monitor} <- monitors,
        do: assert_receive({:DOWN, ^monitor, :process, ^pid, _}, 500)

    assert_receive {:initializing, replacement}, 750
    assert_receive {:started, other}, 750
    send(replacement, :open)
    assert eventually(fn -> Flock.whereis(:slow) == replacement end)
    assert eventually(fn -> Flock.whereis(:quick) == other end)
  end

  @tag interval: 5_000
  test "an uncertain session keeps its locks until the last worker has stopped" do
    probe = start_supervised!({Postgrex, config()})
    declare(Supervisor.child_spec({Barrier, self()}, shutdown: :infinity), key: :slow)
    assert_receive {:init, barrier}, 500
    assert eventually(fn -> Flock.whereis(:slow) == barrier end)
    worker = running(:quick)
    monitor = Process.monitor(worker)

    state = :sys.replace_state(Flock, &%{&1 | timeout: 50})
    :ok = :sys.suspend(state.session)
    send(Flock, :tick)

    # The slow worker delays neither its sibling nor the closed admission.
    assert_receive {:stopping, ^barrier}, 500
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert :disconnected = Flock.status()
    assert locked?(probe, :slow)
    send(Flock, :tick)
    assert :disconnected = Flock.status()
    refute_received {:started, _}

    send(barrier, :finish)
    assert eventually(fn -> not locked?(probe, :slow) end)
  end

  test "stopping the coordinator still aborts a blocked init when its session dies", %{root: root} do
    gate = blocked(:slow)
    monitor = Process.monitor(gate)
    session = :sys.get_state(Flock).session
    task = Task.async(fn -> Supervisor.terminate_child(root, Flock.Coordinator) end)
    assert Task.yield(task, 20) == nil
    assert Process.alive?(gate)
    Process.exit(session, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^gate, :killed}, 500
    assert :ok = Task.await(task, 500)
  end

  test "a drain finishes a blocked init before it replies and never publishes it" do
    gate = blocked(:slow)
    first = Task.async(&Flock.drain/0)
    assert eventually(fn -> Flock.status() == :draining end)
    second = Task.async(&Flock.drain/0)
    # A drain that takes long keeps checking its session.
    send(Flock, :tick)
    assert :draining = Flock.status()
    assert Process.alive?(gate)
    send(gate, :open)
    assert [:ok, :ok] = Task.await_many([first, second], 500)
    refute Process.alive?(gate)
    refute_received {:initializing, _}
  end

  test "a slow worker does not hold back the locks of others during a drain" do
    probe = start_supervised!({Postgrex, config()})
    declare(Supervisor.child_spec({Barrier, self()}, shutdown: :infinity), key: :slow)
    assert_receive {:init, barrier}, 500
    assert eventually(fn -> Flock.whereis(:slow) == barrier end)
    keys = [:first, :second, :third]
    Enum.each(keys, &running/1)
    drain = Task.async(&Flock.drain/0)
    assert_receive {:stopping, ^barrier}, 500
    assert eventually(fn -> not Enum.any?(keys, &locked?(probe, &1)) end)
    assert locked?(probe, :slow)
    assert Task.yield(drain, 0) == nil
    send(barrier, :finish)
    assert :ok = Task.await(drain, 500)
    assert eventually(fn -> not locked?(probe, :slow) end)
  end

  test "a killed runner cannot leave its worker behind while the key moves on" do
    declare(Supervisor.child_spec({Barrier, self()}, shutdown: :infinity), key: :orphan)
    assert_receive {:init, orphan}, 500
    assert eventually(fn -> Flock.whereis(:orphan) == orphan end)
    monitor = Process.monitor(orphan)
    Process.exit(parent(orphan), :kill)
    assert_receive {:init, replacement}, 750
    assert_received {:DOWN, ^monitor, :process, ^orphan, :killed}
    assert eventually(fn -> Flock.whereis(:orphan) == replacement end)
    Process.exit(replacement, :kill)
  end

  test "a killed coordinator takes its workers along" do
    worker = running(:any)
    monitor = Process.monitor(worker)
    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 500
    assert_receive {:started, replacement}, 750
    assert eventually(fn -> Flock.whereis(:any) == replacement end)
  end

  for {name, options, reason} <- [
        {"a brutal kill", [shutdown: :brutal_kill], :killed},
        {"an exceeded timeout", [shutdown: 20], :killed}
      ] do
    test "#{name} ends a worker that would not finish terminating" do
      spec = Supervisor.child_spec({Barrier, self()}, unquote(options))
      declare(spec, key: :stubborn)
      assert_receive {:init, barrier}, 500
      assert eventually(fn -> Flock.whereis(:stubborn) == barrier end)
      monitor = Process.monitor(barrier)
      assert :ok = Flock.drain()
      assert_received {:DOWN, ^monitor, :process, ^barrier, unquote(reason)}
    end
  end

  test "a supervisor runs as a worker and stops with its own children" do
    children = [{Worker, self()}]
    start = {Supervisor, :start_link, [children, [strategy: :one_for_one]]}
    declare(%{id: :tree, type: :supervisor, start: start}, key: :tree)
    assert_receive {:started, leaf}, 500
    monitor = Process.monitor(leaf)
    assert :ok = Flock.drain()
    assert_received {:DOWN, ^monitor, :process, ^leaf, :shutdown}
  end

  def explode, do: raise("no configuration")

  test "failed starts explain themselves and release the lock" do
    probe = start_supervised!({Postgrex, config()})

    log =
      capture_log(fn ->
        declare(%{id: :raising, start: {__MODULE__, :explode, []}}, key: :raising)
        declare(%{id: :invalid, start: {Agent, :start_link, []}, shutdown: -1}, key: :invalid)
        assert eventually(fn -> not locked?(probe, :raising) and not locked?(probe, :invalid) end)
        send(Flock, :tick)
        assert :ready = Flock.status()
        # Runners log before they exit, so their lock is free only afterwards.
        assert eventually(fn -> map_size(:sys.get_state(Flock).active) == 0 end)
      end)

    assert log =~ "Flock could not start :raising: ** (RuntimeError) no configuration"
    assert log =~ "Flock could not start :invalid: {:error, {:invalid_shutdown, -1}}"
  end

  defp checkpointed(action) do
    declare({Resumable, self()},
      key: :saved,
      handoff_timeout: 1_500,
      checkpoint: [adapter: StalledStore, interval: 20]
    )

    assert eventually(fn -> is_pid(Flock.whereis(:saved)) end)
    worker = Flock.whereis(:saved)
    # Changing the state before the first save avoids an unknown snapshot.
    :ok = GenServer.call(worker, {:set, {self(), action}, false})
    assert_receive {:saving, saver}, 500
    {worker, saver}
  end

  test "a slow checkpoint store cannot keep a worker alive after revocation" do
    {worker, saver} = checkpointed(:wait)
    monitor = Process.monitor(worker)
    Process.exit(:sys.get_state(Flock).session, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 300
    assert Process.alive?(saver)
    send(saver, :finish)
    assert eventually(fn -> Flock.whereis(:saved) not in [nil, worker] end)
  end

  test "a slow checkpoint store cannot keep a worker alive without its coordinator" do
    {worker, saver} = checkpointed(:wait)
    monitor = Process.monitor(worker)
    Process.exit(Process.whereis(Flock), :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}, 300
    send(saver, :finish)
  end

  def forward(_, _, metadata, recipient), do: send(recipient, {:saved, metadata.result})

  test "a checkpoint store that dies reports an error and leaves the worker running" do
    {worker, _} = checkpointed(:crash)
    handler = make_ref()
    event = [:flock, :checkpoint, :save]
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
    # Two rounds show that the timer survives a failed save.
    for _ <- 1..2, do: assert_receive({:saved, :error}, 500)
    assert GenServer.call(worker, :read) == {self(), :crash}
    assert Flock.whereis(:saved) == worker
  end

  test "a handoff requested as its worker crashes is still answered" do
    declare({Resumable, self()}, key: :crashing, handoff: true)
    assert eventually(fn -> is_pid(Flock.whereis(:crashing)) end)
    worker = Flock.whereis(:crashing)
    runner = parent(worker)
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

  test "a checkpoint store that cannot be read never permits a clean start" do
    handler = make_ref()
    event = [:flock, :child, :failure]
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward_failure/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
    declare({Worker, self()}, key: :offline, checkpoint: [adapter: StalledStore])
    for _ <- 1..2, do: assert_receive({:failed, :startup}, 500)
    refute_received {:started, _}
    assert Flock.whereis(:offline) == nil
  end

  def forward_failure(_, _, metadata, recipient), do: send(recipient, {:failed, metadata.reason})

  test "reports from runners that no longer own a key are ignored" do
    worker = running(:any)
    lock_id = Session.id(FlockLab, :any)
    send(Flock, {:started, lock_id, self(), self()})
    send(Flock, {:kept, lock_id, self(), :defer})
    assert :ready = Flock.status()
    assert Flock.whereis(:any) == worker
    assert length(:pg.get_members(Flock.Groups, {FlockLab, :worker, :any})) == 1
  end
end
