defmodule Flock.PlacementTest do
  use ExUnit.Case
  import FlockLab
  alias FlockLab.Worker

  test "a single node runs the whole group and accepts dynamic overrides" do
    start_supervised!({Flock, repo: FlockLab, interval: 20})

    start_supervised!(
      Flock.singleton({Worker, self()}, key: :video, anti_affinity: :heavy, weight: 10)
    )

    start_supervised!(Flock.distributed(Worker, anti_affinity: :heavy, weight: 5))
    assert {:ok, worker} = Flock.start_child(Worker, self())
    assert eventually(fn -> is_pid(Flock.whereis(:video)) end)
    assert Flock.whereis({Worker, self()}) == worker
    assert GenServer.call(Flock.via({Worker, self()}), :ping) == :pong
    assert {:ok, ^worker} = Flock.start_child(Worker, self())
    assert {:error, :conflict} = Flock.start_child(Worker, self(), weight: 3)
    assert :ok = Flock.terminate_child(Worker, self())
    refute Process.alive?(worker)
    assert {:ok, replacement} = Flock.start_child(Worker, self(), weight: 3)
    assert replacement != worker
    assert Flock.whereis(:video) != nil
  end

  test "a family without placement options uses its module as the name" do
    start_supervised!({Flock, repo: FlockLab})
    start_supervised!(Flock.distributed(Worker))
    assert {:ok, worker} = Flock.start_child(Worker, self())
    assert worker == Flock.whereis({Worker, self()})
  end

  test "invalid placement options fail before starting workers" do
    assert_raise ArgumentError, ~r/weight/, fn -> Flock.singleton(Worker, weight: 0) end

    assert_raise ArgumentError, ~r/passive/, fn ->
      Flock.init(repo: FlockLab, rebalance: :sometimes)
    end
  end
end
