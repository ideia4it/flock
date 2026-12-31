defmodule FlockLab.Worker do
  use GenServer
  def start_link(parent), do: GenServer.start_link(__MODULE__, parent)

  def init(parent) do
    send(parent, {:started, self()})
    {:ok, parent}
  end

  def handle_info(:ping, state), do: {:noreply, state}
  def handle_call(:ping, _, state), do: {:reply, :pong, state}
end
