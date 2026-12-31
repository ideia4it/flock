defmodule Flock.MetricsTest do
  use ExUnit.Case
  alias Flock.Metrics

  def forward(event, measurements, metadata, recipient) do
    send(recipient, {event, measurements, metadata})
  end

  test "a late reader sees live counts and unavailable coordinators stay visible" do
    handler = make_ref()
    :ok = :telemetry.attach_many(handler, Metrics.events(), &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
    start_supervised!({Flock, repo: FlockLab, interval: 25})
    start_supervised!(Flock.singleton({Agent, &Map.new/0}, weight: 8))
    assert_receive {[:flock, :lock, :attempt], %{duration: duration}, %{result: :acquired}}, 500
    assert duration >= 0
    assert_receive {[:flock, :child, :start], %{count: 1}, %{namespace: FlockLab}}, 500

    assert_receive {[:flock, :coordinator, :sample], %{workers: 1, declared: 1},
                    %{status: :ready}},
                   500

    assert [%{workers: 1, weight: 8, modules: %{Agent => 1}}] = Metrics.snapshot()
    :sys.suspend(Flock)

    try do
      assert [%{status: :unavailable}] = Metrics.snapshot(Flock, 10)
    after
      :sys.resume(Flock)
    end

    :ok = Flock.drain()
    assert_receive {[:flock, :child, :stop], _, %{reason: :shutdown}}
    assert [%{workers: 0, status: :draining}] = Metrics.snapshot()
  end
end
