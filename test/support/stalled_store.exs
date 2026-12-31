defmodule FlockLab.StalledStore do
  # The worker's snapshot is `{test, action}`, so each test controls its own save.
  @behaviour Flock.Checkpoint

  @impl true
  def save(_, {_, {test, :wait}}) do
    send(test, {:saving, self()})

    receive do
      :finish -> :ok
    end
  end

  def save(_, {_, {test, :crash}}) do
    send(test, {:saving, self()})
    Process.exit(self(), :kill)
  end

  @impl true
  def load({_, :offline}), do: {:error, :offline}
  def load(_), do: :not_found
end
