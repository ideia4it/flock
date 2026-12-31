defmodule Flock.Balancer do
  @moduledoc """
  Placement preference for new work. Return a member of the given node list.
  PostgreSQL resolves competing claims even if membership differs between peers.
  """
  @callback choose_node(term(), [node()]) :: node()
  @doc "Rendezvous hashing with a deterministic tie breaker."
  def choose_node(key, nodes) do
    Enum.max_by(nodes, fn candidate ->
      {Flock.Session.id("placement", {key, candidate}), candidate}
    end)
  end
end
