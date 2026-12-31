# Closed-loop smoke benchmark. Use a disposable database.
defmodule FlockBench do
  alias Flock.DynamicSupervisor, as: Pool

  def run do
    n = String.to_integer(System.get_env("KEYS", "200"))
    concurrency = String.to_integer(System.get_env("CLIENTS", "16"))
    true = n > 0 and concurrency > 0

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

      measure("create", 1..n, concurrency, ensure)
      hot = Flock.whereis(1)
      measure("same key", 1..(10 * n), concurrency, fn _ -> ^hot = ensure.(1) end)

      measure("lookup", 1..(10 * n), concurrency, fn i ->
        true = is_pid(Flock.whereis(1 + rem(i, n)))
      end)

      {us, :ok} = :timer.tc(fn -> Flock.drain() end)
      IO.puts("drain #{n} children: #{us} us")
    after
      Supervisor.stop(root)
    end
  end

  defp timed(fun, key) do
    start = System.monotonic_time(:nanosecond)
    fun.(key)
    (System.monotonic_time(:nanosecond) - start) / 1000
  end

  defp measure(label, keys, concurrency, fun) do
    {elapsed, times} =
      :timer.tc(fn ->
        keys
        |> Task.async_stream(fn key -> timed(fun, key) end,
          max_concurrency: concurrency,
          timeout: 10_000
        )
        |> Enum.map(fn {:ok, us} -> us end)
      end)

    sorted = Enum.sort(times)
    n = length(times)
    metrics = for p <- [50, 95, 99, 100], do: "p#{p}=#{Enum.at(sorted, ceil(p * n / 100) - 1)}"

    IO.puts(
      "#{label}: #{n} calls, #{round(n * 1_000_000 / elapsed)} calls/s, us #{Enum.join(metrics, " ")}"
    )
  end
end

FlockBench.run()
