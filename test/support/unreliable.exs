defmodule FlockLab.Unreliable do
  @behaviour Flock.Handoff
  alias FlockLab.Resumable

  def child_spec(argument), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [argument]}}

  # The switch holds the result of the next start: `:ok` or an error tuple.
  def start_link({parent, switch}) do
    send(parent, {:attempt, switch})
    with :ok <- Agent.get(switch, & &1), do: Resumable.start_link(parent)
  end

  @impl true
  defdelegate handoff(state, context), to: Resumable
  @impl true
  defdelegate restore(data, state, context), to: Resumable
end
