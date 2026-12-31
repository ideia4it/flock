defmodule FlockLab.MemoryStore do
  @behaviour Flock.Checkpoint
  @impl true
  def save(key, snapshot) do
    Agent.update(__MODULE__, &Map.put(&1, key, {:ok, snapshot}))
  end

  @impl true
  def load(key), do: Agent.get(__MODULE__, &Map.get(&1, key, :not_found))
end
