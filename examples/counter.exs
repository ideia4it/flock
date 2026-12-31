# Run this file with mix run examples/counter.exs from a checkout.
Code.require_file("counter.ex", __DIR__)

defmodule Example do
  def run do
    children = [
      {Flock, namespace: "counter-example", connection: []},
      Flock.singleton({Example.Counter, 10}, key: :shared),
      {Flock.DynamicSupervisor, name: Example.Accounts}
    ]

    {:ok, root} = Supervisor.start_link(children, strategy: :one_for_one)

    try do
      key = {:account, 42}

      {:ok, pid} =
        Flock.DynamicSupervisor.ensure_child(Example.Accounts, {Example.Counter, 0}, key: key)

      {:ok, ^pid} =
        Flock.DynamicSupervisor.ensure_child(Example.Accounts, {Example.Counter, 0}, key: key)

      IO.puts("Account: #{GenServer.call(Flock.via(key), :increment)}")
      IO.puts("Shared: #{GenServer.call(Flock.via(:shared), :increment)}")
      :ok = Flock.DynamicSupervisor.terminate_child(Example.Accounts, key)
      :ok = Flock.drain()
    after
      Supervisor.stop(root)
    end
  end
end

Example.run()
