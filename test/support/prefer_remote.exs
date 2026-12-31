defmodule FlockLab.PreferRemote do
  @behaviour Flock.Balancer
  @impl true
  def choose_node(_, _), do: :other
end
