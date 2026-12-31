ExUnit.start(timeout: 2_000)

for file <- ~w(flock_lab worker prefer_remote barrier) do
  Code.require_file("support/#{file}.exs", __DIR__)
end

unless Node.alive?() do
  {_, 0} = System.cmd("epmd", ["-daemon"])
  {:ok, _} = Node.start(:"flock_test_#{System.pid()}@127.0.0.1", :longnames)
end
