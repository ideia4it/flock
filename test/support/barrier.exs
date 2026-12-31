defmodule FlockLab.Barrier do
  use GenServer
  def start_link(parent), do: GenServer.start_link(__MODULE__, parent)
  @impl true
  def init(parent) do
    Process.flag(:trap_exit, true)
    send(parent, {:init, self()})
    {:ok, parent}
  end

  @impl true
  def terminate(_, parent) do
    send(parent, {:stopping, self()})

    receive do
      :finish -> :ok
    end
  end
end
