defmodule Flock.Balancer do
  @moduledoc """
  Selects a preferred node for a new claim using rendezvous hashing.

  In passive mode healthy workers stay in place. Other candidates defer for
  one reconciliation round. PostgreSQL arbitrates competing attempts even when
  peers see different membership.

  ## Examples

  To prefer one node while it is available, implement the callback in its own file:

      defmodule MyApp.Placement do
        @behaviour Flock.Balancer

        @impl true
        def choose_node(key, nodes) do
          preferred = :"primary@cluster"
          if preferred in nodes, do: preferred, else: Flock.Balancer.choose_node(key, nodes)
        end
      end

  Configure the same module on every coordinator:

      {Flock, namespace: "billing", repo: MyApp.Repo, balancer: MyApp.Placement}
  """
  @doc """
  Returns one of the candidates tied on group count and total weight. Keep the choice deterministic,
  fast and independent of list order.

  ## Examples

      MyApp.Placement.choose_node(:recovery, [node()])
  """
  @callback choose_node(term(), [node()]) :: node()
  @doc """
  Ranks a nonempty list of candidates by key, breaking ties by node name.

  ## Examples

      iex> Flock.Balancer.choose_node(:recovery, [:east])
      :east
      iex> chosen = Flock.Balancer.choose_node(:recovery, [:east, :west])
      iex> chosen == Flock.Balancer.choose_node(:recovery, [:west, :east])
      true
  """
  def choose_node(key, nodes) do
    Enum.max_by(nodes, fn candidate ->
      {Flock.Session.id("placement", {key, candidate}), candidate}
    end)
  end
end
