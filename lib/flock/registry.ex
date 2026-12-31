defmodule Flock.Registry do
  @moduledoc false
  def whereis_name({server, key}), do: Flock.whereis(key, server) || :undefined

  def send(name, msg) do
    case whereis_name(name) do
      :undefined -> exit({:badarg, {name, msg}})
      pid -> Kernel.send(pid, msg)
    end
  end
end
