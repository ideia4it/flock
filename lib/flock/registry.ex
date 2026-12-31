defmodule Flock.Registry do
  @moduledoc false
  def whereis_name({server, key}), do: Flock.whereis(key, server) || :undefined

  def send(name, message) do
    case whereis_name(name) do
      :undefined -> exit({:badarg, {name, message}})
      pid -> Kernel.send(pid, message)
    end
  end
end
