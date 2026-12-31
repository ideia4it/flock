defmodule FlockLab.Resumable do
  use GenServer
  @behaviour Flock.Handoff
  def start_link(parent), do: GenServer.start_link(__MODULE__, parent)
  @impl true
  def init(parent), do: {:ok, %{parent: parent, offset: 0, busy: false}}
  @impl true
  def handle_call({:set, offset, busy}, _, state),
    do: {:reply, :ok, %{state | offset: offset, busy: busy}}

  def handle_call(:read, _, state), do: {:reply, state.offset, state}

  @impl Flock.Handoff
  def handoff(state, context) do
    send(state.parent, {:snapshot, self(), context})
    if state.busy, do: :defer, else: {:ok, state.offset}
  end

  @impl Flock.Handoff
  def restore(offset, state, context) do
    send(state.parent, {:restore, self(), context, offset})
    if offset == :invalid, do: {:error, :invalid}, else: {:ok, %{state | offset: offset}}
  end
end
