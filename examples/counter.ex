defmodule Example.Counter do
  use GenServer
  def start_link(initial), do: GenServer.start_link(__MODULE__, initial)
  @impl true
  def init(initial), do: {:ok, initial}
  @impl true
  def handle_call(:increment, _from, value), do: {:reply, value + 1, value + 1}
end
