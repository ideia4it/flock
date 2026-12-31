defmodule FlockLab.Gate do
  # Traps exits before blocking, so only a kill can end it during init.
  use GenServer
  def start_link(options), do: GenServer.start_link(__MODULE__, options)

  @impl true
  def init({parent, state}) do
    Process.flag(:trap_exit, true)
    send(parent, {:initializing, self()})

    receive do
      :open -> {:ok, state}
    end
  end
end
