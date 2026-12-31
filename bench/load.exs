# Closed-loop smoke benchmark. Use a disposable database.
defmodule FlockBench do
  alias Flock.DynamicSupervisor, as: Pool

  def run do
    key_count = String.to_integer(System.get_env("KEYS", "200"))
    concurrency = String.to_integer(System.get_env("CLIENTS", "16"))
    true = key_count > 0 and concurrency > 0

    children = [
      {Flock, namespace: "bench-#{System.pid()}", connection: []},
      {Pool, name: Workers}
    ]

    {:ok, root} = Supervisor.start_link(children, strategy: :one_for_one)

    try do
      :ready = Flock.status()
      spec = {Agent, &Map.new/0}

      ensure = fn key ->
        {:ok, pid} = Pool.ensure_child(Workers, spec, key: key, timeout: 5000)
        pid
      end

      measure("create", 1..key_count, concurrency, ensure)
      existing_worker = Flock.whereis(1)

      measure("same key", 1..(10 * key_count), concurrency, fn _ ->
        ^existing_worker = ensure.(1)
      end)

      measure("lookup", 1..(10 * key_count), concurrency, fn iteration ->
        true = is_pid(Flock.whereis(1 + rem(iteration, key_count)))
      end)

      {drain_microseconds, :ok} = :timer.tc(fn -> Flock.drain() end)
      IO.puts("drain #{key_count} children: #{drain_microseconds} us")
    after
      Supervisor.stop(root)
    end
  end

  defp timed(operation, key) do
    start = System.monotonic_time(:nanosecond)
    operation.(key)
    (System.monotonic_time(:nanosecond) - start) / 1000
  end

  defp measure(label, keys, concurrency, operation) do
    {elapsed, times} =
      :timer.tc(fn ->
        keys
        |> Task.async_stream(fn key -> timed(operation, key) end,
          max_concurrency: concurrency,
          timeout: 10_000
        )
        |> Enum.map(fn {:ok, microseconds} -> microseconds end)
      end)

    sorted = Enum.sort(times)
    sample_count = length(times)

    metrics =
      for percentile <- [50, 95, 99, 100],
          do: "p#{percentile}=#{Enum.at(sorted, ceil(percentile * sample_count / 100) - 1)}"

    IO.puts(
      "#{label}: #{sample_count} calls, #{round(sample_count * 1_000_000 / elapsed)} calls/s, us #{Enum.join(metrics, " ")}"
    )
  end
end

FlockBench.run()
