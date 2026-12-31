defmodule FlockLab.Worker do
  use GenServer
  def start_link(parent), do: GenServer.start_link(__MODULE__, parent)

  def init(parent) do
    send(parent, {:started, self()})
    {:ok, parent}
  end

  def handle_info(:ping, s), do: {:noreply, s}
  def handle_call(:ping, _, s), do: {:reply, :pong, s}
end
