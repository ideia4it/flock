# Run this file with mix run examples/counter.exs from a checkout.
defmodule Example.Counter do
  use GenServer
  def start_link(initial), do: GenServer.start_link(__MODULE__, initial)
  @impl true
  def init(initial), do: {:ok, initial}
  @impl true
  def handle_call(:increment, _from, value), do: {:reply, value + 1, value + 1}
end

defmodule Example do
  alias Flock.DynamicSupervisor, as: Pool

  def run do
    children = [
      {Flock, namespace: "counter-example", connection: []},
      Flock.singleton({Example.Counter, 10}, key: :shared),
      {Pool, name: Example.Pool}
    ]

    {:ok, root} = Supervisor.start_link(children, strategy: :one_for_one)

    try do
      key = {:account, 42}
      {:ok, pid} = Pool.ensure_child(Example.Pool, {Example.Counter, 0}, key: key)
      {:ok, ^pid} = Pool.ensure_child(Example.Pool, {Example.Counter, 0}, key: key)
      IO.inspect(GenServer.call(Flock.via(key), :increment), label: "Account")
      IO.inspect(GenServer.call(Flock.via(:shared), :increment), label: "Shared")
      :ok = Pool.terminate_child(Example.Pool, key)
      :ok = Flock.drain()
    after
      Supervisor.stop(root)
    end
  end
end

Example.run()
