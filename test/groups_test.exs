defmodule Flock.GroupsTest do
  # Restarts the shared process-group scope, so this module cannot run async.
  use ExUnit.Case
  import FlockLab
  alias Flock.DynamicSupervisor, as: Pool
  alias FlockLab.Worker

  @moduletag capture_log: true
  @pool __MODULE__.Pool

  setup do
    {:ok, supervisor} = :application.get_supervisor(:flock_otp)
    on_exit(fn -> Supervisor.restart_child(supervisor, Flock.Groups) end)
    start_supervised!({Flock, repo: FlockLab, interval: 5_000})
    start_supervised!({Pool, name: @pool})
    assert {:ok, worker} = Pool.ensure_child(@pool, {Worker, self()}, key: :kept)
    assert_receive {:started, ^worker}
    %{supervisor: supervisor, worker: worker}
  end

  test "memberships return after a crash without waiting for a reconciliation", %{worker: worker} do
    Process.exit(Process.whereis(Flock.Groups), :kill)
    assert eventually(fn -> Flock.whereis(:kept) == worker end)
    assert eventually(fn -> Flock.members() == [Process.whereis(Flock)] end)
    assert eventually(fn -> length(Flock.Metrics.snapshot()) == 1 end)
    group = {FlockLab, :pool, @pool}
    assert eventually(fn -> :pg.get_members(Flock.Groups, group) == [Process.whereis(@pool)] end)
    assert GenServer.call(worker, :ping) == :pong

    # A repeated join would leave a stale member behind after the only leave.
    assert :ok = Pool.terminate_child(@pool, :kept)
    assert Flock.whereis(:kept) == nil
    refute_received {:started, _}
  end

  test "a pending transfer keeps its reservation" do
    start_supervised!(
      Flock.singleton(%{id: :never, start: {Function, :identity, [:ignore]}},
        key: :moving,
        handoff: true
      )
    )

    lock_id = Flock.Session.id(FlockLab, :moving)
    assert eventually(fn -> not Map.has_key?(:sys.get_state(Flock).active, lock_id) end)
    assert :ok = GenServer.call(Flock, {:stage, lock_id, make_ref(), :snapshot})
    group = {FlockLab, :receiving, lock_id}
    scope = Process.whereis(Flock.Groups)
    Process.exit(scope, :kill)
    assert eventually(fn -> Process.whereis(Flock.Groups) not in [nil, scope] end)
    assert eventually(fn -> :pg.get_members(Flock.Groups, group) == [Process.whereis(Flock)] end)
  end

  test "a missing scope hides workers but neither stops them nor crashes callers", context do
    %{supervisor: supervisor, worker: worker} = context
    coordinator = Process.whereis(Flock)
    :ok = Supervisor.terminate_child(supervisor, Flock.Groups)
    assert Flock.whereis(:kept) == nil
    child = {Worker, self()}
    assert {:error, :unavailable} = Pool.ensure_child(@pool, child, key: :hidden)
    assert_receive {:started, hidden}, 500
    send(Flock, :tick)
    assert :ready = Flock.status()

    {:ok, _} = Supervisor.restart_child(supervisor, Flock.Groups)
    assert eventually(fn -> Flock.whereis(:hidden) == hidden end)
    assert {:ok, ^hidden} = Pool.ensure_child(@pool, child, key: :hidden)
    assert Flock.whereis(:kept) == worker
    assert Process.whereis(Flock) == coordinator
    refute_received {:started, _}
  end
end
